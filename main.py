import asyncio
import base64
import concurrent.futures
import hashlib
import hmac
import html as html_lib
import ipaddress
import json
import os
import re
import secrets
import shutil
import subprocess
import tempfile
import threading
import time
from typing import Any, Optional
from urllib.parse import parse_qsl, quote, urlencode, urljoin, urlparse, urlunparse

from cachetools import TTLCache
from curl_cffi import requests as curl_requests
from curl_cffi.requests.errors import RequestsError as CurlRequestsError
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, Response, StreamingResponse
import httpx
from pydantic import BaseModel, HttpUrl
from starlette.background import BackgroundTask
import yt_dlp
from yt_dlp.networking.impersonate import ImpersonateTarget

app = FastAPI(
    title="SaveVibe yt-dlp Backend",
    description="Direct media link extractor, YouTube proxy streamer & FFmpeg muxer for Facebook, YouTube, Instagram, TikTok, and Reddit.",
    version="1.4.0",
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
)

# Optional CORS configuration (Next.js server calls this server-to-server,
# and browser calls /api/merge or /api/proxy directly)
allowed_origins = os.getenv("ALLOWED_ORIGINS", "*").split(",")
app.add_middleware(
    CORSMiddleware,
    allow_origins=[origin.strip() for origin in allowed_origins if origin.strip()],
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
    expose_headers=["Content-Length", "Content-Range", "Accept-Ranges"],
)

API_SECRET = os.getenv("YTDLP_API_SECRET", "").strip()
REQUIRE_API_SECRET = os.getenv("REQUIRE_API_SECRET", "false").strip().lower() in ("1", "true", "yes")
if not API_SECRET:
    print("[SECURITY WARNING] YTDLP_API_SECRET is not set! /api/extract is unauthenticated. Set YTDLP_API_SECRET immediately.")
PREFER_CLIENT_MERGE = os.getenv("PREFER_CLIENT_MERGE", "false").strip().lower() in ("1", "true", "yes")
YOUTUBE_DIRECT_MEDIA_FIRST = os.getenv("YOUTUBE_DIRECT_MEDIA_FIRST", "true").strip().lower() in ("1", "true", "yes")
MAX_CONCURRENT_MERGES = max(1, int(os.getenv("MAX_CONCURRENT_MERGES", "2")))
MAX_MERGE_SIZE_MB = max(50, int(os.getenv("MAX_MERGE_SIZE_MB", "1024")))
MAX_MERGE_SIZE_BYTES = MAX_MERGE_SIZE_MB * 1024 * 1024
SIGNING_SECRET = (API_SECRET or secrets.token_hex(32)).encode("utf-8")
COOKIE_FILE_PATH = "/tmp/ytdlp_cookies.txt"
MERGED_DIR = "/tmp/savevibe_merged"
FFMPEG_PATH = shutil.which("ffmpeg")
FFPROBE_PATH = shutil.which("ffprobe") or (
    os.path.join(os.path.dirname(FFMPEG_PATH), "ffprobe")
    if FFMPEG_PATH and os.path.exists(os.path.join(os.path.dirname(FFMPEG_PATH), "ffprobe"))
    else None
)
NODE_PATH = shutil.which("node") or shutil.which("nodejs")
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/126.0.0.0 Safari/537.36"
)

# In-memory cache (shorter 4-minute TTL prevents expired signed CDN URLs causing 403/failed downloads)
extract_cache: TTLCache[str, dict[str, Any]] = TTLCache(maxsize=300, ttl=240)
extract_locks: dict[str, asyncio.Lock] = {}
# Track temporarily unhealthy YouTube proxies so subsequent attempts skip them
failed_proxies: TTLCache[str, bool] = TTLCache(maxsize=200, ttl=180)
# Pending FFmpeg merge jobs cached for 10 minutes
merge_jobs: TTLCache[str, dict[str, Any]] = TTLCache(maxsize=500, ttl=600)
merge_job_locks: dict[str, asyncio.Lock] = {}
merge_semaphore = asyncio.Semaphore(MAX_CONCURRENT_MERGES)
# Pending proxy streaming jobs cached for 10 minutes
proxy_jobs: TTLCache[str, dict[str, Any]] = TTLCache(maxsize=1000, ttl=600)

STRIP_QUERY_PARAMS = {
    "fbclid",
    "mibextid",
    "igsh",
    "igshid",
    "utm_source",
    "utm_medium",
    "utm_campaign",
    "utm_term",
    "utm_content",
    "rdid",
    "share_url",
    "ref",
    "refsrc",
}


def canonicalize_url(url_str: str) -> str:
    try:
        parsed = urlparse(url_str.strip())
        kept_params = [
            (k, v)
            for k, v in parse_qsl(parsed.query, keep_blank_values=True)
            if k.lower() not in STRIP_QUERY_PARAMS and not k.lower().startswith("utm_")
        ]
        clean_path = parsed.path.rstrip("/") or "/"
        return urlunparse(
            (
                parsed.scheme.lower(),
                parsed.netloc.lower(),
                clean_path,
                parsed.params,
                urlencode(kept_params, doseq=True),
                "",
            )
        )
    except Exception:
        return url_str.strip()


def setup_cookies_file() -> Optional[str]:
    """Write optional Netscape cookies from env vars to /tmp for yt-dlp."""
    b64_cookies = os.getenv("YTDLP_COOKIES_B64", "").strip()
    raw_cookies = os.getenv("YTDLP_COOKIES", "").strip()

    if b64_cookies:
        try:
            decoded = base64.b64decode(b64_cookies).decode("utf-8")
            with open(COOKIE_FILE_PATH, "w", encoding="utf-8") as f:
                f.write(decoded)
            return COOKIE_FILE_PATH
        except Exception as exc:
            print(f"[warn] Failed to decode YTDLP_COOKIES_B64: {exc}")

    if raw_cookies:
        try:
            with open(COOKIE_FILE_PATH, "w", encoding="utf-8") as f:
                f.write(raw_cookies)
            return COOKIE_FILE_PATH
        except Exception as exc:
            print(f"[warn] Failed to write YTDLP_COOKIES: {exc}")

    return None


ACTIVE_COOKIE_FILE = setup_cookies_file()

YOUTUBE_PROXY_FILE = os.getenv(
    "YTDLP_YOUTUBE_PROXY_FILE",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "youtube_proxies.txt"),
).strip()


def parse_proxy_entry(raw: str) -> Optional[str]:
    entry = raw.strip()
    if not entry or entry.startswith("#"):
        return None
    if entry.startswith(("http://", "https://", "socks5://", "socks5h://", "socks4://")):
        return entry
    parts = entry.split(":")
    if len(parts) == 4:
        host, port, user, password = parts
        return f"http://{quote(user, safe='')}:{quote(password, safe='')}@{host}:{port}"
    if len(parts) == 2:
        host, port = parts
        return f"http://{host}:{port}"
    return None


def load_youtube_proxies() -> list[str]:
    raw_env = (
        os.getenv("YTDLP_YOUTUBE_PROXIES", "").strip()
        or os.getenv("YTDLP_PROXY", "").strip()
    )
    entries: list[str] = []
    if raw_env:
        entries = re.split(r"[\s,;]+", raw_env)
    elif YOUTUBE_PROXY_FILE and os.path.exists(YOUTUBE_PROXY_FILE):
        try:
            with open(YOUTUBE_PROXY_FILE, "r", encoding="utf-8") as f:
                entries = re.split(r"[\s,;]+", f.read())
        except Exception as exc:
            print(f"[warn] Failed to read YouTube proxy file: {exc}")

    parsed: list[str] = []
    seen: set[str] = set()
    for item in entries:
        proxy_url = parse_proxy_entry(item)
        if proxy_url and proxy_url not in seen:
            seen.add(proxy_url)
            parsed.append(proxy_url)
    return parsed


YOUTUBE_PROXIES = load_youtube_proxies()
_youtube_proxy_lock = threading.Lock()
_youtube_proxy_idx = 0

# Sticky residential proxy for Instagram (reuses one IP so login cookies don't jump locations)
_raw_ig_sticky_proxy = (
    os.getenv("INSTAGRAM_STICKY_PROXY", "").strip()
    or os.getenv("YTDLP_INSTAGRAM_PROXY", "").strip()
)
INSTAGRAM_STICKY_PROXY: Optional[str] = (
    parse_proxy_entry(_raw_ig_sticky_proxy) if _raw_ig_sticky_proxy else None
)
_ig_sticky_lock = threading.Lock()
_ig_sticky_proxy: Optional[str] = None
ig_dp_cache: TTLCache[str, dict[str, Any]] = TTLCache(maxsize=500, ttl=600)


def get_instagram_sticky_proxy_candidates(
    explicit_proxy: Optional[str] = None,
    max_tries: int = 3,
) -> list[Optional[str]]:
    global _ig_sticky_proxy
    candidates: list[Optional[str]] = []
    seen: set[str] = set()

    def _add(p: Optional[str]) -> None:
        if not p or p in seen:
            return
        seen.add(p)
        candidates.append(p)

    # 1. Explicit CMS sticky proxy has highest priority
    _add(explicit_proxy)
    # 2. Dedicated INSTAGRAM_STICKY_PROXY env var
    _add(INSTAGRAM_STICKY_PROXY)

    # 3. Remembered healthy sticky proxy from YOUTUBE_PROXIES pool
    if YOUTUBE_PROXIES:
        with _ig_sticky_lock:
            sticky = _ig_sticky_proxy
        if sticky and sticky not in failed_proxies:
            _add(sticky)
        healthy = [p for p in YOUTUBE_PROXIES if p not in failed_proxies and p not in seen]
        unhealthy = [p for p in YOUTUBE_PROXIES if p in failed_proxies and p not in seen]
        for p in healthy + unhealthy:
            if len(candidates) >= max_tries:
                break
            _add(p)

    candidates = candidates[:max_tries]
    if not candidates:
        candidates.append(None)
    return candidates


def set_instagram_sticky_proxy(proxy_url: Optional[str]) -> None:
    global _ig_sticky_proxy
    if not proxy_url:
        return
    with _ig_sticky_lock:
        _ig_sticky_proxy = proxy_url


def clear_instagram_sticky_proxy(proxy_url: Optional[str]) -> None:
    global _ig_sticky_proxy
    if not proxy_url:
        return
    failed_proxies[proxy_url] = True
    with _ig_sticky_lock:
        if _ig_sticky_proxy == proxy_url:
            _ig_sticky_proxy = None


def get_youtube_proxy_candidates(max_tries: int = 6, exclude_proxy: Optional[str] = None) -> list[Optional[str]]:
    global _youtube_proxy_idx
    if not YOUTUBE_PROXIES:
        return [None]
    with _youtube_proxy_lock:
        start = _youtube_proxy_idx % len(YOUTUBE_PROXIES)
        _youtube_proxy_idx = (_youtube_proxy_idx + 1) % len(YOUTUBE_PROXIES)
        ordered = [
            YOUTUBE_PROXIES[(start + offset) % len(YOUTUBE_PROXIES)]
            for offset in range(len(YOUTUBE_PROXIES))
        ]
    healthy = [p for p in ordered if p != exclude_proxy and p not in failed_proxies]
    unhealthy = [p for p in ordered if p != exclude_proxy and p in failed_proxies]
    candidates: list[Optional[str]] = (healthy + unhealthy)[:max_tries]
    # Always keep direct (None) as a final fallback in case all proxies fail
    candidates.append(None)
    return candidates


class ExtractRequest(BaseModel):
    url: HttpUrl
    platform: Optional[str] = None
    proxyUrl: Optional[str] = None
    cookies: Optional[str] = None
    userAgent: Optional[str] = None


class InstagramDpRequest(BaseModel):
    username: str
    cookies: Optional[str] = None
    userAgent: Optional[str] = None
    proxyUrl: Optional[str] = None


_rate_limit_lock = threading.Lock()
_rate_limit_buckets: TTLCache[str, tuple[int, float]] = TTLCache(maxsize=4000, ttl=120)


def get_request_client_ip(request: Request) -> str:
    cf_ip = (request.headers.get("cf-connecting-ip") or "").strip()
    if cf_ip:
        return cf_ip
    xff = (request.headers.get("x-forwarded-for") or "").strip()
    if xff:
        return xff.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


def check_backend_rate_limit(request: Request, scope: str, max_requests: int = 45, window_sec: int = 60) -> None:
    ip = get_request_client_ip(request)
    key = f"{scope}:{ip}"
    now = time.time()
    with _rate_limit_lock:
        entry = _rate_limit_buckets.get(key)
        if not entry or entry[1] <= now:
            _rate_limit_buckets[key] = (1, now + window_sec)
            return
        count, reset_at = entry
        if count >= max_requests:
            raise HTTPException(
                status_code=429,
                detail="Too many requests. Please slow down and try again shortly.",
            )
        _rate_limit_buckets[key] = (count + 1, reset_at)


def validate_safe_proxy_url(raw_proxy: str) -> str:
    parsed = urlparse(raw_proxy.strip())
    if parsed.scheme.lower() not in ("http", "https", "socks5", "socks5h"):
        raise HTTPException(status_code=400, detail="Unsupported proxyUrl protocol.")
    host = (parsed.hostname or "").strip().lower()
    if not host or host in ("localhost", "0.0.0.0", "::1") or host.endswith((".local", ".internal")):
        raise HTTPException(status_code=400, detail="Invalid proxyUrl host.")
    try:
        ip_obj = ipaddress.ip_address(host)
        if ip_obj.is_private or ip_obj.is_loopback or ip_obj.is_link_local or ip_obj.is_reserved or ip_obj.is_multicast:
            raise HTTPException(status_code=400, detail="Private or loopback proxyUrl IP is not allowed.")
    except ValueError:
        pass
    return raw_proxy.strip()


def verify_api_key(x_api_key: Optional[str] = Header(default=None)) -> None:
    if REQUIRE_API_SECRET and not API_SECRET:
        raise HTTPException(status_code=503, detail="Backend API secret is not configured.")
    if API_SECRET:
        if not x_api_key or not hmac.compare_digest(x_api_key.encode("utf-8"), API_SECRET.encode("utf-8")):
            raise HTTPException(status_code=401, detail="Unauthorized: Invalid API key.")


def _is_allowed_host_or_subdomain(hostname: str, root_domain: str) -> bool:
    host = hostname.lower().rstrip(".")
    return host == root_domain or host.endswith(f".{root_domain}")


def is_allowed_reddit_host(hostname: str) -> bool:
    return any(
        _is_allowed_host_or_subdomain(hostname, d)
        for d in ("reddit.com", "redd.it", "rxddit.com", "vxreddit.com", "ddreddit.com", "redditmedia.com")
    )


def detect_platform(url_str: str, fallback: Optional[str] = None) -> str:
    try:
        host = (urlparse(url_str).hostname or "").lower()
        if any(_is_allowed_host_or_subdomain(host, d) for d in ("youtube.com", "youtu.be", "youtube-nocookie.com")):
            return "youtube"
        if any(_is_allowed_host_or_subdomain(host, d) for d in ("facebook.com", "fb.watch", "fb.gg", "fb.com")):
            return "facebook"
        if any(_is_allowed_host_or_subdomain(host, d) for d in ("instagram.com", "instagr.am")):
            return "instagram"
        if any(_is_allowed_host_or_subdomain(host, d) for d in ("tiktok.com", "tikwm.com")):
            return "tiktok"
        if is_allowed_reddit_host(host):
            return "reddit"
    except Exception:
        pass
    return (fallback or "unknown").lower()


def format_duration(seconds: Any) -> str:
    if seconds is None:
        return "Public Video"
    try:
        total = int(float(seconds))
        if total <= 0:
            return "Public Video"
        hours, remainder = divmod(total, 3600)
        mins, secs = divmod(remainder, 60)
        if hours > 0:
            return f"{hours}:{mins:02d}:{secs:02d}"
        return f"{mins}:{secs:02d}"
    except (ValueError, TypeError):
        return "Public Video"


def format_filesize(size_bytes: Any) -> Optional[str]:
    if not size_bytes or not isinstance(size_bytes, (int, float)) or size_bytes <= 0:
        return None
    mb = size_bytes / (1024 * 1024)
    if mb >= 1:
        return f"{mb:.1f} MB"
    kb = size_bytes / 1024
    return f"{kb:.0f} KB"


def sanitize_filename(name: str, suffix: str = "", ext: str = "mp4") -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("._")
    cleaned = (cleaned or "SaveVibe_Video")[:45]
    safe_ext = re.sub(r"[^a-z0-9]", "", ext.lower()) or "mp4"
    if suffix:
        return f"{cleaned}_{suffix}.{safe_ext}"
    return f"{cleaned}.{safe_ext}"


def sign_job_id(job_id: str) -> str:
    sig = hmac.new(SIGNING_SECRET, job_id.encode("utf-8"), hashlib.sha256).hexdigest()[:24]
    return f"{job_id}.{sig}"


def verify_signed_token(token: str, store: TTLCache[str, dict[str, Any]]) -> str:
    if "." not in token:
        raise HTTPException(status_code=403, detail="Invalid download token.")
    job_id, provided_sig = token.split(".", 1)
    expected_sig = hmac.new(SIGNING_SECRET, job_id.encode("utf-8"), hashlib.sha256).hexdigest()[:24]
    if not hmac.compare_digest(provided_sig, expected_sig):
        raise HTTPException(status_code=403, detail="Invalid or tampered download token.")
    if job_id not in store:
        raise HTTPException(
            status_code=410,
            detail="Download link expired. Please fetch the video link again.",
        )
    return job_id


def sanitize_job_headers(raw_headers: Any) -> dict[str, str]:
    if not isinstance(raw_headers, dict):
        return {}
    cleaned: dict[str, str] = {}
    for k, v in raw_headers.items():
        if isinstance(k, str) and isinstance(v, str) and v.strip():
            lk = k.lower()
            if lk not in ("host", "content-length", "range", "connection"):
                cleaned[k] = v.strip()
    return cleaned


def register_merge_job(
    *,
    original_url: str,
    title: str,
    height: int,
    platform: str,
    video_fmt: Optional[dict[str, Any]],
    audio_fmt: Optional[dict[str, Any]],
    proxy_url: Optional[str] = None,
    ytdlp_format_spec: Optional[str] = None,
    out_ext: str = "mp4",
    info_headers: Optional[dict[str, str]] = None,
) -> str:
    v_id = str(video_fmt.get("format_id") or "") if video_fmt else ""
    a_id = str(audio_fmt.get("format_id") or "") if audio_fmt else ""
    seed = f"{original_url}|{height}|{v_id}|{a_id}|{out_ext}|{proxy_url or ''}|{ytdlp_format_spec or ''}"
    job_id = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:20]

    v_bytes = int((video_fmt.get("filesize") or video_fmt.get("filesize_approx") or 0) if video_fmt else 0)
    a_bytes = int((audio_fmt.get("filesize") or audio_fmt.get("filesize_approx") or 0) if audio_fmt else 0)

    v_headers = sanitize_job_headers(video_fmt.get("http_headers") if video_fmt else None) or sanitize_job_headers(info_headers)
    a_headers = sanitize_job_headers(audio_fmt.get("http_headers") if audio_fmt else None) or sanitize_job_headers(info_headers)

    existing = merge_jobs.get(job_id)
    ready_path = existing.get("ready_path") if existing and existing.get("ready_path") and os.path.exists(existing["ready_path"]) else None
    ready_ext = existing.get("ready_ext") if ready_path and existing else None

    merge_jobs[job_id] = {
        "original_url": original_url,
        "title": title,
        "height": height,
        "platform": platform,
        "proxy_url": proxy_url,
        "video_url": video_fmt.get("url") if video_fmt else None,
        "audio_url": audio_fmt.get("url") if audio_fmt else None,
        "video_headers": v_headers,
        "audio_headers": a_headers,
        "video_protocol": (video_fmt.get("protocol") or "").lower() if video_fmt else "",
        "audio_protocol": (audio_fmt.get("protocol") or "").lower() if audio_fmt else "",
        "video_fmt_id": v_id,
        "audio_fmt_id": a_id,
        "vcodec": (video_fmt.get("vcodec") or "").lower() if video_fmt else "",
        "acodec": (audio_fmt.get("acodec") or "").lower() if audio_fmt else "",
        "out_ext": out_ext.lower(),
        "est_bytes": v_bytes + a_bytes,
        "ytdlp_format_spec": ytdlp_format_spec,
        "ready_path": ready_path,
        "ready_ext": ready_ext,
        "created_at": time.time(),
    }
    return sign_job_id(job_id)


def register_proxy_job(
    *,
    media_url: str,
    title: str,
    ext: str,
    suffix: str,
    proxy_url: Optional[str],
    referer: Optional[str] = None,
    http_headers: Optional[dict[str, str]] = None,
    original_url: Optional[str] = None,
    platform: Optional[str] = None,
    format_id: Optional[str] = None,
    is_audio: bool = False,
) -> str:
    seed = f"proxy|{media_url}|{suffix}|{proxy_url or ''}"
    job_id = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:20]
    proxy_jobs[job_id] = {
        "media_url": media_url,
        "title": title,
        "ext": ext,
        "suffix": suffix,
        "proxy_url": proxy_url,
        "referer": referer,
        "http_headers": sanitize_job_headers(http_headers),
        "original_url": original_url,
        "platform": platform,
        "format_id": format_id,
        "is_audio": is_audio,
        "created_at": time.time(),
    }
    return sign_job_id(job_id)


def cleanup_old_merged_files(max_age_seconds: int = 180, max_files: int = 5) -> None:
    if not os.path.isdir(MERGED_DIR):
        return
    now = time.time()
    entries: list[tuple[float, str]] = []
    for fname in os.listdir(MERGED_DIR):
        fpath = os.path.join(MERGED_DIR, fname)
        if not os.path.isfile(fpath):
            continue
        try:
            mtime = os.path.getmtime(fpath)
            if now - mtime > max_age_seconds:
                os.remove(fpath)
            else:
                entries.append((mtime, fpath))
        except OSError:
            pass

    if len(entries) > max_files:
        entries.sort(key=lambda item: item[0])
        for _, old_path in entries[: len(entries) - max_files]:
            try:
                os.remove(old_path)
            except OSError:
                pass


def is_direct_http_protocol(fmt: dict[str, Any]) -> bool:
    protocol = (fmt.get("protocol") or "").lower()
    url = (fmt.get("url") or "").lower()
    if not url.startswith(("http://", "https://")):
        return False
    # Exclude HLS/DASH playlists because direct browser download needs single progressive files
    if any(p in protocol for p in ("m3u8", "dash", "rtmp", "rtsp")):
        return False
    if ".m3u8" in url or ".mpd" in url:
        return False
    return True


def is_confirmed_progressive(fmt: dict[str, Any], platform: str = "") -> bool:
    if not is_direct_http_protocol(fmt):
        return False
    vcodec = (fmt.get("vcodec") or "").lower()
    acodec = (fmt.get("acodec") or "").lower()
    # Must explicitly contain both video and audio so user never downloads a muted video
    has_video = vcodec not in ("", "none")
    has_audio = acodec not in ("", "none")
    if has_video and has_audio:
        return True
    # Facebook's direct progressive 'hd' / 'sd' MP4 formats occasionally omit codec strings
    if platform == "facebook" and vcodec != "none" and acodec != "none":
        fid = (fmt.get("format_id") or "").lower()
        note = (fmt.get("format_note") or "").lower()
        ext = (fmt.get("ext") or "").lower()
        if (
            ext == "mp4"
            and "video only" not in note
            and "dash" not in note
            and (fid in ("hd", "sd") or fid.startswith(("hd_", "sd_")))
        ):
            return True
    return False


def is_video_only_stream(fmt: dict[str, Any], allow_dash_hls: bool = False) -> bool:
    url = (fmt.get("url") or "").lower()
    if not url.startswith(("http://", "https://")):
        return False
    if not allow_dash_hls and not is_direct_http_protocol(fmt):
        return False
    vcodec = (fmt.get("vcodec") or "").lower()
    acodec = (fmt.get("acodec") or "").lower()
    return vcodec not in ("", "none") and acodec in ("", "none")


def is_audio_only(fmt: dict[str, Any], allow_dash_hls: bool = False) -> bool:
    url = (fmt.get("url") or "").lower()
    if not url.startswith(("http://", "https://")):
        return False
    if not allow_dash_hls and not is_direct_http_protocol(fmt):
        return False
    vcodec = (fmt.get("vcodec") or "").lower()
    acodec = (fmt.get("acodec") or "").lower()
    return vcodec in ("", "none") and acodec not in ("", "none")


def is_h264_codec(vcodec: str) -> bool:
    c = vcodec.lower()
    return any(k in c for k in ("avc", "h264"))


def is_vpx_codec(vcodec: str) -> bool:
    c = vcodec.lower()
    return any(k in c for k in ("vp8", "vp9", "vp09"))


def is_av1_codec(vcodec: str) -> bool:
    c = vcodec.lower()
    return any(k in c for k in ("av01", "av1"))


def video_codec_score(vcodec: str) -> int:
    c = vcodec.lower()
    if any(k in c for k in ("avc", "h264")):
        return 4
    if any(k in c for k in ("hevc", "h265", "hvc1", "hev1", "mp4v")):
        return 3
    if any(k in c for k in ("av01", "av1")):
        return 2
    if any(k in c for k in ("vp9", "vp09", "vp8")):
        return 1
    return 0


def audio_codec_score(acodec: str) -> int:
    c = acodec.lower()
    if any(k in c for k in ("mp4a", "aac")):
        return 4
    if "mp3" in c:
        return 3
    if any(k in c for k in ("opus", "vorbis")):
        return 2
    return 0


def is_webm_video(fmt: dict[str, Any]) -> bool:
    ext = (fmt.get("ext") or "").lower()
    vcodec = (fmt.get("vcodec") or "").lower()
    return ext == "webm" or is_vpx_codec(vcodec)


def is_webm_audio(fmt: dict[str, Any]) -> bool:
    ext = (fmt.get("ext") or "").lower()
    acodec = (fmt.get("acodec") or "").lower()
    return ext == "webm" or (any(k in acodec for k in ("opus", "vorbis")) and ext not in ("mp4", "m4a", "aac"))


def is_mp4_compatible_audio(fmt: dict[str, Any]) -> bool:
    ext = (fmt.get("ext") or "").lower()
    acodec = (fmt.get("acodec") or "").lower()
    return any(k in acodec for k in ("mp4a", "aac", "mp3")) or ext in ("m4a", "mp4", "aac", "mp3")


def _sanitize_header_value(raw: Optional[str], max_len: int = 400) -> Optional[str]:
    if not raw or not isinstance(raw, str):
        return None
    cleaned = re.sub(r"[\r\n]+", " ", raw).strip()
    if not cleaned:
        return None
    return cleaned[:max_len]


def _write_temp_cookies_file(raw_cookies: str, platform: str) -> Optional[str]:
    text = raw_cookies.strip()
    if not text:
        return None
    lines = text.splitlines()
    looks_netscape = "# Netscape" in text or any(
        (t := line.strip()) and not t.startswith("#") and len(t.split("\t")) >= 7
        for line in lines
    )
    if looks_netscape:
        content = text if text.endswith("\n") else f"{text}\n"
    else:
        domain_map = {
            "instagram": ".instagram.com",
            "facebook": ".facebook.com",
            "tiktok": ".tiktok.com",
            "youtube": ".youtube.com",
            "reddit": ".reddit.com",
        }
        domain = domain_map.get(platform, "")
        if not domain:
            return None
        out_lines = ["# Netscape HTTP Cookie File"]
        normalized = text.replace("\r", " ").replace("\n", "; ")
        for pair in normalized.split(";"):
            if "=" not in pair:
                continue
            name, val = pair.split("=", 1)
            name = name.strip()
            val = val.strip()
            if not name or not val or name.lower() == "cookie":
                continue
            out_lines.append(f"{domain}\tTRUE\t/\tTRUE\t0\t{name}\t{val}")
        if len(out_lines) <= 1:
            return None
        content = "\n".join(out_lines) + "\n"

    fd, temp_path = tempfile.mkstemp(prefix="savevibe_ck_", suffix=".txt")
    try:
        os.chmod(temp_path, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
        return temp_path
    except Exception:
        try:
            os.remove(temp_path)
        except OSError:
            pass
        return None


def extract_with_ytdlp(
    url_str: str,
    platform: str,
    proxy_url: Optional[str] = None,
    youtube_clients: Optional[list[str]] = None,
    cookies_raw: Optional[str] = None,
    user_agent: Optional[str] = None,
) -> dict[str, Any]:
    safe_ua = _sanitize_header_value(user_agent)
    ydl_opts: dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        "noplaylist": True,
        "socket_timeout": 9 if (platform == "youtube" and proxy_url) else 15,
        "retries": 1 if (platform == "youtube" and proxy_url) else 2,
        "extractor_retries": 1 if (platform == "youtube" and proxy_url) else 2,
        "nocheckcertificate": True,
        "geo_bypass": True,
        "writesubtitles": False,
        "writeautomaticsub": False,
        "writethumbnail": False,
        "writeinfojson": False,
        "getcomments": False,
        "extract_flat": False,
        "format_sort": ["vcodec:h264", "acodec:aac", "ext:mp4:m4a"],
        "http_headers": {
            "User-Agent": (
                safe_ua
                or (
                    "Mozilla/5.0 (compatible; Discordbot/2.0; +https://discordapp.com)"
                    if platform == "reddit"
                    else DEFAULT_USER_AGENT
                )
            ),
            "Accept-Language": "en-US,en;q=0.9",
            **({"Cookie": "over18=1"} if platform == "reddit" else {}),
        },
        **(
            {"impersonate": ImpersonateTarget.from_str("chrome")}
            if platform == "instagram"
            else {}
        ),
    }

    # Use residential proxy for YouTube or when explicitly configured via Admin Panel
    if proxy_url:
        ydl_opts["proxy"] = proxy_url

    if platform == "youtube":
        ydl_opts["remote_components"] = ["ejs:github"]
        if youtube_clients:
            ydl_opts["extractor_args"] = {"youtube": {"player_client": youtube_clients}}

    if NODE_PATH:
        ydl_opts["js_runtimes"] = {"node": {}}

    temp_cookie_file: Optional[str] = None
    if cookies_raw and cookies_raw.strip():
        temp_cookie_file = _write_temp_cookies_file(cookies_raw, platform)

    if temp_cookie_file:
        ydl_opts["cookiefile"] = temp_cookie_file
    elif ACTIVE_COOKIE_FILE and os.path.exists(ACTIVE_COOKIE_FILE):
        ydl_opts["cookiefile"] = ACTIVE_COOKIE_FILE

    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url_str, download=False)
    finally:
        if temp_cookie_file and os.path.exists(temp_cookie_file):
            try:
                os.remove(temp_cookie_file)
            except OSError:
                pass

    if not info:
        raise ValueError("Could not extract video information from this URL.")

    # Handle playlist/carousel wrapper if yt-dlp returns entries
    carousel_slides: list[dict[str, Any]] = []
    if "entries" in info and isinstance(info["entries"], list) and len(info["entries"]) > 0:
        for entry in info["entries"]:
            if not isinstance(entry, dict):
                continue
            best_url = ""
            best_w = None
            best_h = None
            entry_thumbs = entry.get("thumbnails")
            if isinstance(entry_thumbs, list) and entry_thumbs:
                sorted_thumbs = sorted(
                    [t for t in entry_thumbs if isinstance(t, dict) and isinstance(t.get("url"), str)],
                    key=lambda t: int(t.get("width") or 0),
                    reverse=True,
                )
                if sorted_thumbs:
                    best_url = sorted_thumbs[0]["url"]
                    best_w = sorted_thumbs[0].get("width")
                    best_h = sorted_thumbs[0].get("height")
            if not best_url and isinstance(entry.get("thumbnail"), str):
                best_url = entry["thumbnail"]
            if best_url:
                carousel_slides.append({
                    "imageUrl": best_url,
                    "width": best_w,
                    "height": best_h,
                    "type": "video" if entry.get("duration") else "image",
                })
        first_entry = next((e for e in info["entries"] if e), None)
        if first_entry:
            info = first_entry

    info_headers = sanitize_job_headers(info.get("http_headers"))
    formats = info.get("formats") or []

    # Fallback: some single-format responses put direct url directly on `info`
    if not formats and info.get("url"):
        formats = [info]

    progressive_formats = [f for f in formats if is_confirmed_progressive(f, platform)]
    direct_audio_formats = [f for f in formats if is_audio_only(f, allow_dash_hls=False)]
    any_audio_formats = direct_audio_formats or [f for f in formats if is_audio_only(f, allow_dash_hls=True)]

    # Direct HTTP video-only streams (Facebook/Instagram 720p/1080p/2K/4K DASH streams)
    direct_video_only_formats = [f for f in formats if is_video_only_stream(f, allow_dash_hls=False)]
    video_only_formats = list(direct_video_only_formats)
    if not video_only_formats and FFMPEG_PATH:
        video_only_formats = [f for f in formats if is_video_only_stream(f, allow_dash_hls=True)]

    # For TikTok, exclude watermarked formats (including download_addr) and prefer MP4
    if platform == "tiktok":
        no_watermark = [
            f
            for f in progressive_formats
            if "watermark" not in (f.get("format_id") or "").lower()
            and "watermark" not in (f.get("format_note") or "").lower()
            and not (f.get("format_id") or "").lower().startswith("download")
            and (f.get("ext") or "").lower() in ("mp4", "")
        ]
        if no_watermark:
            progressive_formats = no_watermark

    # Only if there are NO confirmed progressive formats AND NO separate audio streams
    # (e.g., single-file extractor fallback or silent Reddit GIFs/videos without an audio track)
    if not progressive_formats and not any_audio_formats:
        if platform == "reddit" and direct_video_only_formats:
            progressive_formats = list(direct_video_only_formats)
        else:
            progressive_formats = [
                f
                for f in formats
                if is_direct_http_protocol(f)
                and (f.get("ext") or "").lower() == "mp4"
                and (f.get("vcodec") or "").lower() != "none"
                and (f.get("acodec") or "").lower() != "none"
            ]

    def audio_sort_key(f: dict[str, Any]) -> tuple[int, int, int, float]:
        a_score = audio_codec_score(f.get("acodec") or "")
        ext = (f.get("ext") or "").lower()
        is_m4a_mp4 = 1 if ext in ("m4a", "mp4", "aac") else 0
        abr = float(f.get("abr") or f.get("tbr") or 0.0)
        # Prefer 96-165 kbps AAC/M4A (saves 30-50% audio bandwidth vs bloated 256k streams)
        in_sweet_spot = 1 if 80.0 <= abr <= 165.0 else 0
        dist_score = -abs(abr - 128.0) if abr > 0 else -999.0
        return (a_score, is_m4a_mp4, in_sweet_spot, dist_score)

    # Best audio formats (prefer ~128k AAC/MP4A in m4a/mp4 for MP4 container, and keep WebM/Opus pair if video is WebM)
    best_direct_audio = None
    best_direct_mp4_audio = None
    best_direct_webm_audio = None
    if direct_audio_formats:
        direct_audio_formats.sort(key=audio_sort_key, reverse=True)
        best_direct_audio = direct_audio_formats[0]
        best_direct_mp4_audio = next(
            (f for f in direct_audio_formats if is_mp4_compatible_audio(f)),
            None,
        )
        best_direct_webm_audio = next(
            (f for f in direct_audio_formats if is_webm_audio(f)),
            None,
        )

    best_merge_mp4_audio = best_direct_mp4_audio
    best_merge_webm_audio = best_direct_webm_audio
    best_merge_audio = best_direct_mp4_audio or best_direct_audio
    if any_audio_formats:
        sorted_any_audio = sorted(any_audio_formats, key=audio_sort_key, reverse=True)
        if not best_merge_mp4_audio:
            best_merge_mp4_audio = next(
                (f for f in sorted_any_audio if is_mp4_compatible_audio(f)),
                None,
            )
        if not best_merge_webm_audio:
            best_merge_webm_audio = next(
                (f for f in sorted_any_audio if is_webm_audio(f)),
                None,
            )
        if not best_merge_audio:
            best_merge_audio = best_merge_mp4_audio or sorted_any_audio[0]

    def snap_standard_height(val: int) -> int:
        for std in (2160, 1440, 1080, 720, 540, 480, 360, 240, 144):
            if abs(val - std) <= 12:
                return std
        return val

    def effective_height(fmt: dict[str, Any]) -> int:
        w = int(fmt.get("width") or 0)
        h = int(fmt.get("height") or 0)
        if w > 0 and h > 0:
            if w >= 3840 and h >= 1500:
                return max(2160, snap_standard_height(min(w, h)))
            if w >= 2560 and h >= 1000:
                return max(1440, snap_standard_height(min(w, h)))
            if w >= 1920 and h >= 800:
                return max(1080, snap_standard_height(min(w, h)))
            if w >= 1280 and h >= 500 and w > h:
                return max(720, snap_standard_height(min(w, h)))
            return snap_standard_height(min(w, h))
        return snap_standard_height(h) if h > 0 else 0

    def sort_key(f: dict[str, Any]) -> tuple[int, int, int, int, float]:
        height = effective_height(f)
        vcodec = f.get("vcodec") or ""
        h264 = 1 if is_h264_codec(vcodec) else 0
        is_mp4 = 1 if (f.get("ext") or "").lower() == "mp4" else 0
        v_score = video_codec_score(vcodec)
        tbr = float(f.get("tbr") or 0.0)
        return (height, h264, is_mp4, v_score, tbr)

    progressive_formats.sort(key=sort_key, reverse=True)
    video_only_formats.sort(key=sort_key, reverse=True)

    platform_display = {
        "facebook": "Facebook",
        "youtube": "YouTube",
        "instagram": "Instagram",
        "tiktok": "TikTok",
        "reddit": "Reddit",
    }.get(platform, platform.capitalize())

    title = (info.get("title") or info.get("description") or f"{platform_display} Video").strip()
    title = re.sub(r"\s+", " ", title)[:160]

    author = (
        info.get("uploader")
        or info.get("channel")
        or info.get("creator")
        or info.get("uploader_id")
        or f"{platform_display} Creator"
    )
    if platform == "tiktok" and author and not str(author).startswith("@") and info.get("uploader_id"):
        author = f"@{info.get('uploader_id')}"

    thumbnail = info.get("thumbnail") or ""
    if not thumbnail and isinstance(info.get("thumbnails"), list) and info["thumbnails"]:
        thumbnail = info["thumbnails"][-1].get("url") or ""

    duration = format_duration(info.get("duration"))
    view_count = info.get("view_count")
    views = (
        f"{int(view_count):,} views"
        if isinstance(view_count, (int, float)) and view_count > 0
        else "Public Video"
    )

    def make_quality_label(fmt: dict[str, Any], default_label: str, eff_h: Optional[int] = None) -> str:
        h = eff_h if eff_h is not None else effective_height(fmt)
        if h >= 2160:
            return f"{h}p 4K UHD"
        if h >= 1440:
            return f"{h}p 2K QHD"
        if h >= 1080:
            return f"{h}p Full HD"
        if h >= 720:
            return f"{h}p HD"
        if h >= 480:
            return f"{h}p SD"
        if h > 0:
            return f"{h}p"
        note = fmt.get("format_note")
        return str(note) if note else default_label

    # Build deduplicated video candidates by actual video resolution:
    # 1. Prefer confirmed progressive H.264/MP4 format at a given height (instant direct download, already has audio)
    # 2. For resolutions that only exist as video-only + separate audio:
    #    - Prefer fast native server FFmpeg (/api/merge) whenever FFMPEG_PATH is available (default)
    #    - Fall back to client-side ffmpeg.wasm only when server FFmpeg is unavailable (or PREFER_CLIENT_MERGE=true)
    candidates: list[dict[str, Any]] = []
    seen_heights: set[int] = set()

    for f in progressive_formats:
        h = effective_height(f)
        if h > 0 and h in seen_heights:
            continue
        if h > 0:
            seen_heights.add(h)
        candidates.append({"fmt": f, "eff_height": h, "requires_merge": False, "client_merge": False})

    def append_client_merge_candidates() -> None:
        if not best_direct_audio:
            return
        for f in direct_video_only_formats:
            h = effective_height(f)
            if h > 0 and h in seen_heights:
                continue
            if h > 0:
                seen_heights.add(h)
            elif len(candidates) > 0:
                continue
            paired_audio = (
                (best_direct_webm_audio or best_direct_audio)
                if is_webm_video(f)
                else (best_direct_mp4_audio or best_direct_audio)
            )
            candidates.append(
                {
                    "fmt": f,
                    "eff_height": h,
                    "audio_fmt": paired_audio,
                    "requires_merge": True,
                    "client_merge": True,
                }
            )

    def append_server_merge_candidates() -> None:
        if not (FFMPEG_PATH and best_merge_audio):
            return
        for f in video_only_formats:
            h = effective_height(f)
            if h > 0 and h in seen_heights:
                continue
            if h > 0:
                seen_heights.add(h)
            elif len(candidates) > 0:
                continue
            # Pair video & audio for zero-CPU stream copy (-c copy) without video re-encoding:
            # - VP8/VP9 + Opus/Vorbis -> .webm (or .mkv if audio is AAC/M4A)
            # - AV1 + Opus/Vorbis -> .mkv; AV1 + AAC/M4A -> .mp4
            # - H.264/HEVC + AAC/M4A -> .mp4
            vcodec_str = (f.get("vcodec") or "").lower()
            v_ext = (f.get("ext") or "").lower()
            if is_vpx_codec(vcodec_str) or v_ext == "webm":
                paired_audio = best_merge_webm_audio or best_merge_audio
                if paired_audio and is_webm_audio(paired_audio):
                    out_ext = "webm"
                elif paired_audio and is_mp4_compatible_audio(paired_audio):
                    out_ext = "mkv"
                else:
                    out_ext = "webm"
            elif is_av1_codec(vcodec_str):
                if best_merge_mp4_audio and v_ext != "webm":
                    paired_audio = best_merge_mp4_audio
                    out_ext = "mp4"
                else:
                    paired_audio = best_merge_webm_audio or best_merge_audio
                    out_ext = "mkv" if (paired_audio and is_webm_audio(paired_audio)) else "mp4"
            else:
                paired_audio = best_merge_mp4_audio or best_merge_audio
                out_ext = "mp4"
            candidates.append(
                {
                    "fmt": f,
                    "eff_height": h,
                    "audio_fmt": paired_audio,
                    "out_ext": out_ext,
                    "requires_merge": True,
                    "client_merge": False,
                }
            )

    if PREFER_CLIENT_MERGE:
        append_client_merge_candidates()
        append_server_merge_candidates()
    else:
        append_server_merge_candidates()
        if not FFMPEG_PATH:
            append_client_merge_candidates()

    # Fallback: if no progressive and no paired video+audio candidates, try generic yt-dlp+ffmpeg HLS/DASH merge
    if not candidates and FFMPEG_PATH and formats:
        highest = max(
            (int(f.get("height") or 0) for f in formats if (f.get("vcodec") or "").lower() != "none"),
            default=0,
        )
        token = register_merge_job(
            original_url=url_str,
            title=title,
            height=highest,
            platform=platform,
            video_fmt=None,
            audio_fmt=None,
            proxy_url=proxy_url if platform == "youtube" else None,
            ytdlp_format_spec="bestvideo[vcodec^=avc]+bestaudio[acodec^=mp4a]/bestvideo[ext=mp4]+bestaudio[ext=m4a]/bestvideo+bestaudio/best",
            info_headers=info_headers,
        )
        candidates.append(
            {
                "fmt": {
                    "height": highest,
                    "ext": "mp4",
                    "url": f"/api/merge?token={token}&dl=0",
                    "download_url": f"/api/merge?token={token}&dl=1",
                },
                "requires_merge": True,
                "client_merge": False,
                "synthetic": True,
            }
        )

    if not candidates:
        if video_only_formats and not best_direct_audio and not FFMPEG_PATH:
            raise ValueError(
                "No direct audio stream found for client-side merging, and server FFmpeg is unavailable."
            )
        raise ValueError(
            "No direct downloadable MP4 link found. The video may be private or require login."
        )

    # Sort all final candidates highest resolution first
    candidates.sort(
        key=lambda item: (
            int(item.get("eff_height") if item.get("eff_height") is not None else effective_height(item["fmt"])),
            0 if item["requires_merge"] else 1,
            float(item["fmt"].get("tbr") or 0.0),
        ),
        reverse=True,
    )

    prog_preview_url: Optional[str] = None
    best_progressive_preview: Optional[str] = None
    if progressive_formats:
        # Pick lightweight ~360p-480p progressive stream for preview to avoid wasting HD bandwidth
        preview_prog = next(
            (f for f in reversed(progressive_formats) if effective_height(f) >= 360),
            progressive_formats[-1],
        )
        prog_token = register_proxy_job(
            media_url=preview_prog["url"],
            title=title,
            ext=(preview_prog.get("ext") or "mp4").lower(),
            suffix="preview",
            proxy_url=proxy_url if platform == "youtube" else None,
            referer=get_referer_for_url(preview_prog["url"]),
            http_headers=preview_prog.get("http_headers") or info_headers,
            original_url=url_str,
            platform=platform,
            format_id=str(preview_prog.get("format_id") or ""),
            is_audio=False,
        )
        prog_preview_url = f"/api/proxy?token={prog_token}&dl=0"
        best_progressive_preview = prog_preview_url

    # Materialize final URLs (direct CDN / client-side merge pair / fallback server /api/merge)
    resolved_videos: list[dict[str, Any]] = []
    for item in candidates:
        vfmt = item["fmt"]
        afmt = item.get("audio_fmt") or best_merge_audio
        h = int(item.get("eff_height") if item.get("eff_height") is not None else effective_height(vfmt))
        is_client_merge = bool(item.get("client_merge"))

        if item.get("synthetic"):
            preview_url = vfmt["url"]
            download_url = vfmt["download_url"]
            video_url = None
            audio_url = None
            vcodec = ""
            acodec = ""
            video_ext = "mp4"
            audio_ext = "m4a"
            est_size = None
            ext = "MP4"
        elif is_client_merge and afmt:
            raw_v_ext = (vfmt.get("ext") or "mp4").lower()
            raw_a_ext = (afmt.get("ext") or "m4a").lower()
            if platform == "youtube":
                v_token = register_proxy_job(
                    media_url=vfmt["url"],
                    title=title,
                    ext=raw_v_ext,
                    suffix=f"{h}p_video" if h > 0 else "video",
                    proxy_url=proxy_url,
                    referer="https://www.youtube.com/",
                    http_headers=vfmt.get("http_headers") or info_headers,
                    original_url=url_str,
                    platform=platform,
                    format_id=str(vfmt.get("format_id") or ""),
                    is_audio=False,
                )
                a_token = register_proxy_job(
                    media_url=afmt["url"],
                    title=title,
                    ext=raw_a_ext,
                    suffix="audio",
                    proxy_url=proxy_url,
                    referer="https://www.youtube.com/",
                    http_headers=afmt.get("http_headers") or info_headers,
                    original_url=url_str,
                    platform=platform,
                    format_id=str(afmt.get("format_id") or ""),
                    is_audio=True,
                )
                video_url = f"/api/proxy?token={v_token}&dl=0"
                audio_url = f"/api/proxy?token={a_token}&dl=0"
            else:
                video_url = vfmt["url"]
                audio_url = afmt["url"]
            preview_url = best_progressive_preview or video_url
            download_url = video_url
            vcodec = (vfmt.get("vcodec") or "").lower()
            acodec = (afmt.get("acodec") or "").lower()
            video_ext = raw_v_ext
            audio_ext = raw_a_ext
            v_bytes = vfmt.get("filesize") or vfmt.get("filesize_approx") or 0
            a_bytes = afmt.get("filesize") or afmt.get("filesize_approx") or 0
            est_size = format_filesize(v_bytes + a_bytes) if (v_bytes and a_bytes) else format_filesize(v_bytes)
            ext = "WEBM" if (is_webm_video(vfmt) and is_webm_audio(afmt)) else "MP4"
        elif item["requires_merge"]:
            out_ext = (item.get("out_ext") or "mp4").lower()
            token = register_merge_job(
                original_url=url_str,
                title=title,
                height=h,
                platform=platform,
                video_fmt=vfmt,
                audio_fmt=afmt,
                proxy_url=proxy_url if platform == "youtube" else None,
                out_ext=out_ext,
                info_headers=info_headers,
            )
            preview_url = best_progressive_preview or f"/api/merge?token={token}&dl=1"
            download_url = f"/api/merge?token={token}&dl=1"
            video_url = None
            audio_url = None
            vcodec = (vfmt.get("vcodec") or "").lower()
            acodec = (afmt.get("acodec") or "").lower() if afmt else ""
            video_ext = (vfmt.get("ext") or "mp4").lower()
            audio_ext = (afmt.get("ext") or "m4a").lower() if afmt else "m4a"
            v_bytes = vfmt.get("filesize") or vfmt.get("filesize_approx") or 0
            a_bytes = (afmt.get("filesize") or afmt.get("filesize_approx") or 0) if afmt else 0
            est_size = format_filesize(v_bytes + a_bytes) if (v_bytes and a_bytes) else format_filesize(v_bytes)
            ext = out_ext.upper()
        else:
            raw_ext = (vfmt.get("ext") or "mp4").lower()
            p_token = register_proxy_job(
                media_url=vfmt["url"],
                title=title,
                ext=raw_ext,
                suffix=f"{h}p" if h > 0 else "SD",
                proxy_url=proxy_url if platform == "youtube" else None,
                referer=get_referer_for_url(vfmt["url"]),
                http_headers=vfmt.get("http_headers") or info_headers,
                original_url=url_str,
                platform=platform,
                format_id=str(vfmt.get("format_id") or ""),
                is_audio=False,
            )
            preview_url = f"/api/proxy?token={p_token}&dl=0"
            download_url = f"/api/proxy?token={p_token}&dl=1"
            video_url = preview_url
            audio_url = None
            vcodec = (vfmt.get("vcodec") or "").lower()
            acodec = (vfmt.get("acodec") or "").lower()
            video_ext = raw_ext
            audio_ext = ""
            est_size = format_filesize(vfmt.get("filesize") or vfmt.get("filesize_approx"))
            ext = raw_ext.upper()

        resolved_videos.append(
            {
                "fmt": vfmt,
                "height": h,
                "requires_merge": item["requires_merge"],
                "requires_client_merge": is_client_merge,
                "preview_url": preview_url,
                "download_url": download_url,
                "video_url": video_url,
                "audio_url": audio_url,
                "vcodec": vcodec,
                "acodec": acodec,
                "video_ext": video_ext,
                "audio_ext": audio_ext,
                "size": est_size,
                "ext": ext,
            }
        )

    hd_entry = resolved_videos[0]
    sd_entry = (
        resolved_videos[-1]
        if platform == "tiktok" and len(resolved_videos) > 1
        else (resolved_videos[1] if len(resolved_videos) > 1 else None)
    )

    hd_label = make_quality_label(hd_entry["fmt"], "HD Quality", hd_entry["height"])
    hd_size = hd_entry["size"] or hd_label

    def build_quality_payload(entry: dict[str, Any], q_title: str) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "quality": q_title,
            "url": entry["preview_url"],
            "downloadUrl": entry["download_url"],
            "size": entry["size"] or q_title,
            "format": entry["ext"],
            "requiresClientMerge": entry["requires_client_merge"],
        }
        if entry["requires_client_merge"] and entry["video_url"] and entry["audio_url"]:
            payload.update(
                {
                    "videoUrl": entry["video_url"],
                    "audioUrl": entry["audio_url"],
                    "vcodec": entry["vcodec"],
                    "acodec": entry["acodec"],
                    "videoExt": entry["video_ext"],
                    "audioExt": entry["audio_ext"],
                }
            )
        return payload

    quality_list: list[dict[str, Any]] = []
    if platform == "tiktok":
        sd_target = sd_entry or hd_entry
        sd_label = make_quality_label(sd_target["fmt"], "Standard Quality")
        sd_size = sd_target["size"] or sd_label

        quality_list.extend(
            [
                {
                    "id": "sd",
                    "quality": "Standard quality (without watermark)",
                    "label": "Standard quality (without watermark)",
                    "sublabel": f"Watermark-Free • {sd_size}",
                    "url": sd_target["preview_url"],
                    "downloadUrl": sd_target["download_url"],
                    "qualityLabel": "Standard quality (without watermark)",
                    "format": sd_target["ext"],
                    "badge": "NO WATERMARK",
                    "requiresClientMerge": sd_target["requires_client_merge"],
                    "videoUrl": sd_target["video_url"],
                    "audioUrl": sd_target["audio_url"],
                    "vcodec": sd_target["vcodec"],
                    "acodec": sd_target["acodec"],
                    "videoExt": sd_target["video_ext"],
                    "audioExt": sd_target["audio_ext"],
                },
                {
                    "id": "hd",
                    "quality": "High quality (without watermark)",
                    "label": "High quality (without watermark)",
                    "sublabel": f"Watermark-Free • {hd_size}",
                    "url": hd_entry["preview_url"],
                    "downloadUrl": hd_entry["download_url"],
                    "qualityLabel": "High quality (without watermark)",
                    "format": hd_entry["ext"],
                    "badge": "HD • NO WATERMARK",
                    "requiresClientMerge": hd_entry["requires_client_merge"],
                    "videoUrl": hd_entry["video_url"],
                    "audioUrl": hd_entry["audio_url"],
                    "vcodec": hd_entry["vcodec"],
                    "acodec": hd_entry["acodec"],
                    "videoExt": hd_entry["video_ext"],
                    "audioExt": hd_entry["audio_ext"],
                },
            ]
        )
    else:
        # Both Facebook and Instagram: strictly reflect the exact resolutions the video supports,
        # sorted highest supported quality down to lowest (never fabricating unsupported resolutions).
        for idx, entry in enumerate(resolved_videos[:6]):
            h = entry["height"]
            q_id = f"{h}p" if h > 0 else ("hd" if idx == 0 else f"sd_{idx}")
            q_title = make_quality_label(
                entry["fmt"],
                "Original Quality" if idx == 0 else "Standard Quality",
                h if h > 0 else None,
            )
            v_ext = entry["ext"]
            v_size = entry["size"] or ("HD Video + Audio" if entry["requires_merge"] else "Direct MP4")
            audio_note = "Video + Audio" if entry["requires_merge"] else "Audio Included"

            q_item: dict[str, Any] = {
                "id": q_id,
                "quality": q_title,
                "label": q_title,
                "sublabel": f"{v_size} • {audio_note}",
                "url": entry["preview_url"],
                "downloadUrl": entry["download_url"],
                "qualityLabel": q_title,
                "format": v_ext,
                "badge": q_title,
                "requiresClientMerge": entry["requires_client_merge"],
            }
            if entry["requires_client_merge"] and entry["video_url"] and entry["audio_url"]:
                q_item.update(
                    {
                        "videoUrl": entry["video_url"],
                        "audioUrl": entry["audio_url"],
                        "vcodec": entry["vcodec"],
                        "acodec": entry["acodec"],
                        "videoExt": entry["video_ext"],
                        "audioExt": entry["audio_ext"],
                    }
                )
            quality_list.append(q_item)

    selected_audio = (
        (best_direct_mp4_audio or best_direct_audio)
        if platform == "youtube"
        else best_direct_audio
    )
    audio_preview_url: Optional[str] = None
    audio_download_url: Optional[str] = None
    if selected_audio:
        raw_a_ext = (selected_audio.get("ext") or "m4a").lower()
        a_token = register_proxy_job(
            media_url=selected_audio["url"],
            title=title,
            ext=raw_a_ext,
            suffix="audio",
            proxy_url=proxy_url if platform == "youtube" else None,
            referer=get_referer_for_url(selected_audio["url"]),
            http_headers=selected_audio.get("http_headers") or info_headers,
            original_url=url_str,
            platform=platform,
            format_id=str(selected_audio.get("format_id") or ""),
            is_audio=True,
        )
        audio_preview_url = f"/api/proxy?token={a_token}&dl=0"
        audio_download_url = f"/api/proxy?token={a_token}&dl=1"

        if platform != "tiktok":
            a_ext = raw_a_ext.upper()
            a_size = (
                format_filesize(selected_audio.get("filesize") or selected_audio.get("filesize_approx"))
                or "Direct Audio"
            )
            quality_list.append(
                {
                    "id": "audio",
                    "quality": "Audio",
                    "label": f"{a_ext} - Audio Only",
                    "sublabel": f"{a_size} • High Quality Audio",
                    "url": audio_preview_url,
                    "downloadUrl": audio_download_url,
                    "qualityLabel": f"{a_ext} Audio Only",
                    "format": a_ext,
                    "badge": "AUDIO",
                    "requiresClientMerge": False,
                }
            )

    qualities: dict[str, Any] = {
        "hd": build_quality_payload(
            hd_entry,
            "High quality (without watermark)" if platform == "tiktok" else hd_label,
        )
    }

    if platform == "tiktok":
        sd_target = sd_entry or hd_entry
        qualities["sd"] = build_quality_payload(
            sd_target, "Standard quality (without watermark)"
        )
    elif sd_entry:
        sd_label = make_quality_label(sd_entry["fmt"], "SD", sd_entry["height"])
        qualities["sd"] = build_quality_payload(sd_entry, sd_label)

    if selected_audio and audio_preview_url and audio_download_url and platform != "tiktok":
        a_ext = (selected_audio.get("ext") or "m4a").upper()
        a_size = (
            format_filesize(selected_audio.get("filesize") or selected_audio.get("filesize_approx"))
            or "Audio Track"
        )
        qualities["audio"] = {
            "quality": f"{a_ext} Audio",
            "url": audio_preview_url,
            "downloadUrl": audio_download_url,
            "size": a_size,
            "format": a_ext,
            "requiresClientMerge": False,
        }

    # Never fall back previewUrl to /api/merge (prevents full server merge just for thumbnail preview)
    resolved_preview_url = prog_preview_url or best_progressive_preview

    return {
        "id": f"{platform}_{info.get('id') or abs(hash(url_str))}",
        "originalUrl": url_str,
        "title": title,
        "author": str(author),
        "views": views,
        "duration": duration,
        "thumbnail": thumbnail,
        "platform": platform_display,
        "isSingleQuality": False,
        "previewUrl": resolved_preview_url,
        "bestVideoUrl": hd_entry["video_url"] or hd_entry["download_url"],
        "bestAudioUrl": audio_download_url,
        "qualityList": quality_list,
        "qualities": qualities,
        **({"slides": carousel_slides} if carousel_slides else {}),
    }


def get_referer_for_url(url: str) -> Optional[str]:
    lower = url.lower()
    if "youtube.com" in lower or "youtu.be" in lower or "googlevideo.com" in lower:
        return "https://www.youtube.com/"
    if "fbcdn" in lower or "facebook" in lower:
        return "https://www.facebook.com/"
    if "instagram" in lower or "cdninstagram" in lower:
        return "https://www.instagram.com/"
    if "tiktok" in lower or "tiktokcdn" in lower or "tikwm" in lower:
        return "https://www.tiktok.com/"
    if "reddit" in lower or "redd.it" in lower:
        return "https://www.reddit.com/"
    if "audiomack" in lower:
        return "https://audiomack.com/"
    return None


def is_youtube_ip_bound(url: str) -> bool:
    try:
        parsed = urlparse(url)
        if "googlevideo.com" not in parsed.netloc.lower():
            return False
        qs = dict(parse_qsl(parsed.query))
        return bool(qs.get("ip"))
    except Exception:
        return False


def build_upstream_headers(
    url: str,
    custom_headers: Optional[dict[str, str]] = None,
    explicit_referer: Optional[str] = None,
    range_header: Optional[str] = None,
) -> dict[str, str]:
    headers: dict[str, str] = {
        "User-Agent": DEFAULT_USER_AGENT,
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
    }
    if custom_headers:
        for k, v in custom_headers.items():
            lk = k.lower()
            if lk not in ("host", "content-length", "range", "connection") and v:
                headers[k] = v

    has_referer = any(k.lower() == "referer" for k in headers)
    ua_val = next((v for k, v in headers.items() if k.lower() == "user-agent"), DEFAULT_USER_AGENT)
    if not has_referer:
        ref = explicit_referer or get_referer_for_url(url)
        # Only attach browser Referer if not impersonating a native Android/iOS YouTube client
        if ref and ("googlevideo.com" not in url.lower() or "Mozilla" in ua_val):
            headers["Referer"] = ref

    if range_header:
        headers["Range"] = range_header
    return headers


def looks_like_text_payload(sample: bytes) -> bool:
    head = sample.lstrip()[:32].lower()
    return head.startswith((b"<!doctype", b"<html", b"<head", b"{", b"error"))


def download_stream_to_file(
    url: str,
    dest_path: str,
    timeout: int = 30,
    proxy_url: Optional[str] = None,
    custom_headers: Optional[dict[str, str]] = None,
) -> None:
    base_headers = build_upstream_headers(url, custom_headers=custom_headers)
    http_timeout = httpx.Timeout(connect=10.0, read=float(timeout), write=20.0, pool=10.0)
    chunk_span = 4 * 1024 * 1024  # 4 MB Range chunks bypass YouTube single-stream throttling

    with httpx.Client(proxy=proxy_url, follow_redirects=True, timeout=http_timeout) as client:
        # Probe/fetch first 4 MB chunk using Range to get Content-Range and avoid single-GET throttling
        probe_headers = {**base_headers, "Range": f"bytes=0-{chunk_span - 1}"}
        bytes_written = 0
        total_expected: Optional[int] = None
        next_offset = 0
        checked_magic = False

        with client.stream("GET", url, headers=probe_headers) as resp:
            if resp.status_code >= 400:
                raise RuntimeError(f"Upstream CDN returned HTTP {resp.status_code}")
            ctype = (resp.headers.get("content-type") or "").lower()
            if "text/html" in ctype or "application/json" in ctype or "text/plain" in ctype:
                raise RuntimeError(f"Upstream CDN returned unexpected {ctype} instead of media.")

            if resp.status_code == 206:
                cr = resp.headers.get("content-range") or ""
                match = re.search(r"bytes\s+\d+-(\d+)/(\d+)", cr)
                if match:
                    chunk_end = int(match.group(1))
                    total_expected = int(match.group(2))
                    next_offset = chunk_end + 1
            else:
                len_hdr = resp.headers.get("content-length")
                if len_hdr and len_hdr.isdigit():
                    total_expected = int(len_hdr)

            if total_expected is not None and total_expected > MAX_MERGE_SIZE_BYTES:
                raise RuntimeError(f"Media stream exceeds the {MAX_MERGE_SIZE_MB} MB server merge limit.")

            with open(dest_path, "wb") as f:
                for chunk in resp.iter_bytes(chunk_size=131072):
                    if not chunk:
                        continue
                    if not checked_magic:
                        checked_magic = True
                        if looks_like_text_payload(chunk):
                            raise RuntimeError("Upstream CDN returned an invalid text/HTML response.")
                    bytes_written += len(chunk)
                    if bytes_written > MAX_MERGE_SIZE_BYTES:
                        raise RuntimeError(f"Media stream exceeded the {MAX_MERGE_SIZE_MB} MB server merge limit.")
                    f.write(chunk)

        # If server honored Range (206) and more bytes remain, fetch remaining 4 MB chunks
        if total_expected is not None and next_offset > 0 and bytes_written < total_expected:
            with open(dest_path, "ab") as f:
                while bytes_written < total_expected:
                    end_byte = min(bytes_written + chunk_span - 1, total_expected - 1)
                    r_headers = {**base_headers, "Range": f"bytes={bytes_written}-{end_byte}"}
                    chunk_ok = False
                    last_err: Optional[Exception] = None
                    for _attempt in range(2):
                        try:
                            chunk_written = 0
                            with client.stream("GET", url, headers=r_headers) as r_resp:
                                if r_resp.status_code not in (200, 206):
                                    raise RuntimeError(f"Upstream CDN chunk returned HTTP {r_resp.status_code}")
                                for data in r_resp.iter_bytes(chunk_size=131072):
                                    if data:
                                        chunk_written += len(data)
                                        if bytes_written + chunk_written > MAX_MERGE_SIZE_BYTES:
                                            raise RuntimeError(
                                                f"Media stream exceeded the {MAX_MERGE_SIZE_MB} MB server merge limit."
                                            )
                                        f.write(data)
                            if chunk_written == 0:
                                raise RuntimeError("Upstream CDN returned empty range chunk.")
                            bytes_written += chunk_written
                            chunk_ok = True
                            break
                        except Exception as exc:
                            last_err = exc
                    if not chunk_ok:
                        raise RuntimeError(str(last_err or "Failed to download media range chunk."))

    if bytes_written == 0 or not os.path.exists(dest_path) or os.path.getsize(dest_path) == 0:
        raise RuntimeError("Downloaded upstream media stream was empty.")
    if total_expected is not None and bytes_written < total_expected:
        raise RuntimeError(
            f"Incomplete upstream download ({bytes_written} of {total_expected} bytes received)."
        )


def probe_media_streams(file_path: str) -> dict[str, Any]:
    if not FFPROBE_PATH or not os.path.exists(FFPROBE_PATH):
        return {}
    try:
        res = subprocess.run(
            [
                FFPROBE_PATH,
                "-v",
                "error",
                "-show_entries",
                "stream=codec_type,codec_name,pix_fmt,width,height",
                "-of",
                "json",
                file_path,
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if res.returncode != 0 or not res.stdout:
            return {}
        parsed = json.loads(res.stdout)
        streams = parsed.get("streams") or []
        video_stream = next((s for s in streams if s.get("codec_type") == "video"), None)
        audio_stream = next((s for s in streams if s.get("codec_type") == "audio"), None)
        return {"video": video_stream, "audio": audio_stream}
    except Exception:
        return {}


def remove_file_quietly(path: str) -> None:
    if path and os.path.exists(path):
        try:
            os.remove(path)
        except OSError:
            pass


def ensure_mp4_compatible_output(file_path: str, nonce: str) -> tuple[str, str]:
    """Ensure merged output is container-compatible with ZERO video re-encoding (-c:v copy always).
    - If VP8/VP9/AV1 + Opus/Vorbis ended up in .mp4, remux cleanly via -c copy to .webm or .mkv.
    - If output stays .mp4 and audio is not AAC/MP3, keep -c:v copy and convert ONLY audio to AAC.
    """
    cur_ext = os.path.splitext(file_path)[1].lstrip(".").lower() or "mp4"
    if not FFMPEG_PATH or not FFPROBE_PATH:
        return file_path, cur_ext
    if cur_ext in ("webm", "mkv"):
        return file_path, cur_ext

    probed = probe_media_streams(file_path)
    v_probe = probed.get("video")
    a_probe = probed.get("audio")
    if not v_probe:
        return file_path, cur_ext

    v_codec = (v_probe.get("codec_name") or "").lower()
    a_codec = (a_probe.get("codec_name") or "").lower() if a_probe else ""
    a_is_mp4 = a_codec in ("aac", "mp3", "")
    a_is_webm = a_codec in ("opus", "vorbis")

    if v_codec in ("vp8", "vp9") and (a_is_webm or not a_probe):
        remux_path = f"{file_path}.{nonce}.remux.webm"
        cmd = [FFMPEG_PATH, "-y", "-loglevel", "error", "-i", file_path, "-map", "0:v:0"]
        if a_probe:
            cmd.extend(["-map", "0:a:0"])
        cmd.extend(["-c", "copy", "-avoid_negative_ts", "make_zero", "-f", "webm", remux_path])
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
        if res.returncode == 0 and os.path.exists(remux_path) and os.path.getsize(remux_path) > 0:
            remove_file_quietly(file_path)
            return remux_path, "webm"
        remove_file_quietly(remux_path)

    if v_codec in ("vp8", "vp9", "av1") and a_is_webm:
        remux_path = f"{file_path}.{nonce}.remux.mkv"
        cmd = [FFMPEG_PATH, "-y", "-loglevel", "error", "-i", file_path, "-map", "0:v:0"]
        if a_probe:
            cmd.extend(["-map", "0:a:0"])
        cmd.extend(["-c", "copy", "-avoid_negative_ts", "make_zero", "-f", "matroska", remux_path])
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
        if res.returncode == 0 and os.path.exists(remux_path) and os.path.getsize(remux_path) > 0:
            remove_file_quietly(file_path)
            return remux_path, "mkv"
        remove_file_quietly(remux_path)

    if a_is_mp4:
        return file_path, cur_ext

    # Keep video untouched (-c:v copy) and convert ONLY audio to AAC for MP4 compatibility
    repaired_path = f"{file_path}.{nonce}.fixed.mp4"
    cmd = [
        FFMPEG_PATH,
        "-y",
        "-loglevel",
        "error",
        "-i",
        file_path,
        "-map",
        "0:v:0",
    ]
    if a_probe:
        cmd.extend(["-map", "0:a:0"])
    cmd.extend(["-c:v", "copy"])
    if a_probe:
        cmd.extend(["-c:a", "aac", "-b:a", "192k"])
    cmd.extend(["-movflags", "+faststart", "-avoid_negative_ts", "make_zero", "-f", "mp4", repaired_path])

    res = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
    if res.returncode == 0 and os.path.exists(repaired_path) and os.path.getsize(repaired_path) > 0:
        os.replace(repaired_path, file_path)
        return file_path, "mp4"
    remove_file_quietly(repaired_path)
    return file_path, cur_ext


def merge_media_to_faststart_file(
    job_id: str,
    job: dict[str, Any],
    base_output_path: str,
    use_proxy_for_direct: bool = True,
) -> tuple[str, str]:
    """Download via httpx (chunked Range), probe codecs via ffprobe, stream-copy mux (-c copy / -c:v copy) without video re-encoding, and delete temps."""
    if not FFMPEG_PATH:
        raise RuntimeError("FFmpeg binary is not installed on the server.")

    os.makedirs(MERGED_DIR, exist_ok=True)
    cleanup_old_merged_files(max_age_seconds=180, max_files=5)

    nonce = secrets.token_hex(4)
    platform = (job.get("platform") or "").lower()
    height = int(job.get("height") or 0)
    requested_ext = (job.get("out_ext") or "mp4").lower()
    if requested_ext not in ("mp4", "webm", "mkv"):
        requested_ext = "mp4"

    actual_ext = requested_ext
    part_path = f"{base_output_path}.{nonce}.part"
    v_tmp = f"{base_output_path}.{nonce}.v.tmp"
    a_tmp = f"{base_output_path}.{nonce}.a.tmp"

    video_url = job.get("video_url")
    audio_url = job.get("audio_url")
    video_headers = job.get("video_headers") or None
    audio_headers = job.get("audio_headers") or None
    proxy_url = (job.get("proxy_url") if use_proxy_for_direct else None) if platform == "youtube" else None
    acodec = (job.get("acodec") or "").lower()
    vcodec_hint = (job.get("vcodec") or "").lower()
    video_protocol = job.get("video_protocol") or ""
    audio_protocol = job.get("audio_protocol") or ""

    can_direct_download = (
        bool(video_url)
        and bool(audio_url)
        and not any(p in video_protocol for p in ("m3u8", "dash", "rtmp", "rtsp"))
        and not any(p in audio_protocol for p in ("m3u8", "dash", "rtmp", "rtsp"))
    )

    try:
        merged_ok = False

        if can_direct_download and video_url and audio_url:
            try:
                def download_one(url: str, dest: str, hdrs: Optional[dict[str, str]]) -> None:
                    try:
                        download_stream_to_file(url, dest, 30, proxy_url, hdrs)
                    except Exception:
                        remove_file_quietly(dest)
                        # If direct failed and job has a proxy, retry once via proxy
                        job_proxy = job.get("proxy_url") if platform == "youtube" else None
                        if proxy_url is None and job_proxy:
                            download_stream_to_file(url, dest, 30, job_proxy, hdrs)
                        else:
                            raise

                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                    fut_v = pool.submit(download_one, video_url, v_tmp, video_headers)
                    fut_a = pool.submit(download_one, audio_url, a_tmp, audio_headers)
                    fut_v.result()
                    fut_a.result()

                v_probe = probe_media_streams(v_tmp).get("video")
                a_probe = probe_media_streams(a_tmp).get("audio")

                if FFPROBE_PATH and os.path.exists(FFPROBE_PATH):
                    if not v_probe:
                        raise RuntimeError("Downloaded video stream contained no video track.")
                    if not a_probe:
                        raise RuntimeError("Downloaded audio stream contained no audio track.")

                real_vcodec = (v_probe.get("codec_name") or "").lower() if v_probe else ""
                real_acodec = (a_probe.get("codec_name") or "").lower() if a_probe else acodec

                v_is_vpx = (
                    real_vcodec in ("vp8", "vp9")
                    or (not real_vcodec and is_vpx_codec(vcodec_hint))
                )
                v_is_av1 = (
                    real_vcodec == "av1"
                    or (not real_vcodec and is_av1_codec(vcodec_hint))
                )
                a_is_webm = (
                    real_acodec in ("opus", "vorbis")
                    or (not real_acodec and any(k in acodec for k in ("opus", "vorbis")))
                )
                a_is_mp4 = (
                    real_acodec in ("aac", "mp3")
                    or (not a_probe and any(k in acodec for k in ("mp4a", "aac", "mp3")))
                )

                # NEVER re-encode video (-c:v copy always). Pick native container for zero-CPU -c copy:
                # 1. VP9/VP8 or AV1 + Opus/Vorbis -> .webm (for VP8/VP9) or .mkv (for AV1 / mixed) with -c copy
                # 2. VP8/VP9 + AAC/MP3 -> .mkv with -c copy (zero re-encoding)
                # 3. H.264/HEVC/AV1 + AAC/MP3 -> .mp4 with -c copy
                # 4. H.264/HEVC/AV1 + Opus when .mp4 is required -> -c:v copy -c:a aac
                v_codec_arg = "copy"
                if (v_is_vpx or v_is_av1) and a_is_webm:
                    if v_is_vpx and requested_ext != "mkv":
                        actual_ext = "webm"
                    elif requested_ext == "webm":
                        actual_ext = "webm"
                    else:
                        actual_ext = "mkv"
                    a_codec_arg = "copy"
                elif v_is_vpx:
                    actual_ext = "mkv"
                    a_codec_arg = "copy"
                elif requested_ext == "mkv":
                    actual_ext = "mkv"
                    a_codec_arg = "copy"
                elif requested_ext == "webm" and v_is_av1:
                    actual_ext = "webm" if (a_is_webm or not real_acodec) else "mkv"
                    a_codec_arg = "copy"
                else:
                    actual_ext = "mp4"
                    a_codec_arg = "copy" if a_is_mp4 else "aac"

                def run_ffmpeg_mux(vc: str, ac: str, ext_out: str) -> tuple[int, str, str]:
                    out_file = f"{part_path}.{ext_out}"
                    ffmpeg_fmt = "matroska" if ext_out == "mkv" else ext_out
                    cmd = [
                        FFMPEG_PATH,
                        "-y",
                        "-loglevel",
                        "error",
                        "-i",
                        v_tmp,
                        "-i",
                        a_tmp,
                        "-map",
                        "0:v:0",
                        "-map",
                        "1:a:0",
                    ]
                    if vc == "copy" and ac == "copy":
                        cmd.extend(["-c", "copy"])
                    else:
                        cmd.extend(["-c:v", vc, "-c:a", ac])
                        if ac == "aac":
                            cmd.extend(["-b:a", "192k"])
                        elif ac == "libopus":
                            cmd.extend(["-b:a", "128k"])
                    if ext_out == "mp4":
                        cmd.extend(["-movflags", "+faststart"])
                    cmd.extend(["-avoid_negative_ts", "make_zero", "-shortest", "-f", ffmpeg_fmt, out_file])
                    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=240)
                    return proc.returncode, proc.stderr.strip(), out_file

                rc, err_msg, part_with_ext = run_ffmpeg_mux(v_codec_arg, a_codec_arg, actual_ext)
                # If MP4 audio stream-copy failed, keep -c:v copy and convert ONLY audio to AAC
                if (rc != 0 or not os.path.exists(part_with_ext) or os.path.getsize(part_with_ext) == 0) and actual_ext == "mp4" and a_codec_arg == "copy":
                    remove_file_quietly(part_with_ext)
                    rc, err_msg, part_with_ext = run_ffmpeg_mux("copy", "aac", "mp4")

                # If container muxing still failed (e.g., non-MP4 bitstream), stream-copy both into .mkv with zero re-encoding
                if (rc != 0 or not os.path.exists(part_with_ext) or os.path.getsize(part_with_ext) == 0) and actual_ext != "mkv":
                    remove_file_quietly(part_with_ext)
                    actual_ext = "mkv"
                    rc, err_msg, part_with_ext = run_ffmpeg_mux("copy", "copy", "mkv")

                if rc == 0 and os.path.exists(part_with_ext) and os.path.getsize(part_with_ext) > 0:
                    part_path = part_with_ext
                    merged_ok = True
                else:
                    print(f"[warn] Local FFmpeg merge failed for {job_id}: {err_msg}")
                    remove_file_quietly(part_with_ext)
            except Exception as direct_exc:
                if platform == "youtube" and job.get("proxy_url"):
                    failed_proxies[str(job["proxy_url"])] = True
                print(f"[warn] Concurrent direct merge failed for {job_id}: {direct_exc}")
            finally:
                remove_file_quietly(v_tmp)
                remove_file_quietly(a_tmp)

        if not merged_ok:
            fmt_spec = job.get("ytdlp_format_spec")
            if not fmt_spec:
                v_id = job.get("video_fmt_id")
                a_id = job.get("audio_fmt_id")
                h_filter = f"[height<={height}]" if height > 0 else ""
                if v_id and a_id:
                    fmt_spec = (
                        f"{v_id}+{a_id}/"
                        f"bestvideo{h_filter}[vcodec^=avc]+bestaudio[acodec^=mp4a]/"
                        f"bestvideo{h_filter}[ext=mp4]+bestaudio[ext=m4a]/"
                        f"bestvideo{h_filter}+bestaudio/best"
                    )
                else:
                    fmt_spec = (
                        f"bestvideo{h_filter}[vcodec^=avc]+bestaudio[acodec^=mp4a]/"
                        f"bestvideo{h_filter}[ext=mp4]+bestaudio[ext=m4a]/"
                        f"bestvideo{h_filter}+bestaudio/best"
                    )

            ytdlp_out_tmpl = f"{part_path}.%(ext)s"
            target_merge_fmt = requested_ext if requested_ext in ("mp4", "webm", "mkv") else "mp4"

            proxy_attempts: list[Optional[str]] = (
                get_youtube_proxy_candidates(max_tries=3, exclude_proxy=job.get("proxy_url"))
                if platform == "youtube"
                else [None]
            )
            last_ytdlp_err: Optional[Exception] = None
            candidate_path = ""
            for attempt_idx, attempt_proxy in enumerate(proxy_attempts):
                for ext_candidate in ("mp4", "webm", "mkv", "mp4.mp4"):
                    remove_file_quietly(f"{part_path}.{ext_candidate}")

                merger_args = (
                    ["-c", "copy", "-movflags", "+faststart", "-avoid_negative_ts", "make_zero"]
                    if target_merge_fmt == "mp4"
                    else ["-c", "copy", "-avoid_negative_ts", "make_zero"]
                )
                ydl_opts: dict[str, Any] = {
                    "quiet": True,
                    "no_warnings": True,
                    "noplaylist": True,
                    "socket_timeout": 12,
                    "retries": 2,
                    "http_chunk_size": 10485760,
                    "format": fmt_spec,
                    "format_sort": ["vcodec:h264", "acodec:aac", "ext:mp4:m4a"],
                    "merge_output_format": target_merge_fmt,
                    "ffmpeg_location": os.path.dirname(FFMPEG_PATH),
                    "outtmpl": ytdlp_out_tmpl,
                    "overwrites": True,
                    "http_headers": {
                        "User-Agent": DEFAULT_USER_AGENT,
                        "Accept-Language": "en-US,en;q=0.9",
                    },
                    "postprocessor_args": {
                        "merger": merger_args,
                    },
                }
                if platform == "youtube":
                    ydl_opts["remote_components"] = ["ejs:github"]
                    if attempt_idx > 0:
                        ydl_opts["extractor_args"] = {
                            "youtube": {"player_client": ["android_vr", "tv", "web_embedded", "web"]}
                        }
                if attempt_proxy:
                    ydl_opts["proxy"] = attempt_proxy
                if NODE_PATH:
                    ydl_opts["js_runtimes"] = {"node": {}}
                if ACTIVE_COOKIE_FILE and os.path.exists(ACTIVE_COOKIE_FILE):
                    ydl_opts["cookiefile"] = ACTIVE_COOKIE_FILE

                try:
                    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                        ydl.download([job["original_url"]])
                    found = next(
                        (
                            f"{part_path}.{ext_cand}"
                            for ext_cand in (target_merge_fmt, "mp4", "webm", "mkv")
                            if os.path.exists(f"{part_path}.{ext_cand}") and os.path.getsize(f"{part_path}.{ext_cand}") > 0
                        ),
                        "",
                    )
                    if found:
                        candidate_path = found
                        break
                    raise RuntimeError("FFmpeg merge completed without producing an output file.")
                except Exception as exc:
                    last_ytdlp_err = exc
                    # If strict MP4 container merge failed on VP9/AV1+Opus, retry with MKV (-c copy)
                    if target_merge_fmt == "mp4":
                        try:
                            ydl_opts["merge_output_format"] = "mkv"
                            ydl_opts["postprocessor_args"] = {
                                "merger": ["-c", "copy", "-avoid_negative_ts", "make_zero"],
                            }
                            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                                ydl.download([job["original_url"]])
                            found_mkv = next(
                                (
                                    f"{part_path}.{ext_cand}"
                                    for ext_cand in ("mkv", "webm", "mp4")
                                    if os.path.exists(f"{part_path}.{ext_cand}") and os.path.getsize(f"{part_path}.{ext_cand}") > 0
                                ),
                                "",
                            )
                            if found_mkv:
                                candidate_path = found_mkv
                                break
                        except Exception as mkv_exc:
                            last_ytdlp_err = mkv_exc
                    if attempt_proxy:
                        failed_proxies[attempt_proxy] = True
                    continue

            if not candidate_path:
                raise RuntimeError(str(last_ytdlp_err or "FFmpeg merge failed to produce output."))

            candidate_path, actual_ext = ensure_mp4_compatible_output(candidate_path, nonce)
            part_path = candidate_path

        final_path = f"{base_output_path}.{actual_ext}"
        os.replace(part_path, final_path)
        return final_path, actual_ext
    finally:
        for stray in (
            part_path,
            f"{base_output_path}.{nonce}.part.mp4",
            f"{base_output_path}.{nonce}.part.webm",
            f"{base_output_path}.{nonce}.part.mkv",
            f"{base_output_path}.{nonce}.part.mp4.mp4",
            v_tmp,
            a_tmp,
        ):
            remove_file_quietly(stray)


@app.get("/")
@app.get("/health")
async def health_check():
    return {
        "status": "ok",
        "service": "savevibe-ytdlp-backend",
        "yt_dlp_version": yt_dlp.version.__version__,
        "ffmpeg_installed": bool(FFMPEG_PATH),
        "ffprobe_installed": bool(FFPROBE_PATH),
        "node_installed": bool(NODE_PATH),
        "ffmpeg_path": FFMPEG_PATH,
        "cookies_loaded": bool(ACTIVE_COOKIE_FILE and os.path.exists(ACTIVE_COOKIE_FILE)),
        "youtube_enabled": True,
        "youtube_proxies_loaded": len(YOUTUBE_PROXIES),
        "instagram_sticky_proxy_configured": bool(INSTAGRAM_STICKY_PROXY),
        "prefer_client_merge": PREFER_CLIENT_MERGE,
        "api_secret_configured": bool(API_SECRET),
    }


def is_retryable_youtube_error(message: str) -> bool:
    lower = message.lower()
    retry_markers = (
        "sign in",
        "not a bot",
        "confirm you",
        "403",
        "429",
        "too many requests",
        "proxy",
        "tunnel",
        "timed out",
        "timeout",
        "connection",
        "eof",
        "reset by peer",
        "ssl",
    )
    return any(marker in lower for marker in retry_markers)


REDDIT_BOT_USER_AGENTS = (
    "Mozilla/5.0 (compatible; Discordbot/2.0; +https://discordapp.com)",
    "WhatsApp/2.23.20.0",
    "facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)",
)


def _assert_safe_reddit_url(url_str: str) -> str:
    parsed = urlparse(url_str)
    if parsed.scheme.lower() not in ("http", "https"):
        raise ValueError("Unsupported Reddit URL protocol.")
    host = (parsed.hostname or "").lower()
    if parsed.username or parsed.password or not is_allowed_reddit_host(host):
        raise ValueError("Blocked non-Reddit redirect target.")
    return url_str


def _fetch_reddit_with_safe_redirects(
    client: httpx.Client,
    initial_url: str,
    headers: dict[str, str],
    max_hops: int = 5,
) -> tuple[httpx.Response, str]:
    current_url = _assert_safe_reddit_url(initial_url)
    for hop in range(max_hops + 1):
        resp = client.get(current_url, headers=headers, follow_redirects=False)
        if 300 <= resp.status_code < 400:
            loc = resp.headers.get("location")
            resp.close()
            if not loc or hop == max_hops:
                return resp, current_url
            next_url = str(httpx.URL(current_url).join(loc))
            current_url = _assert_safe_reddit_url(next_url)
            continue
        return resp, current_url
    raise ValueError("Too many Reddit redirects.")


def _parse_iso_duration_sec(raw: Optional[str]) -> Optional[float]:
    if not raw:
        return None
    m = re.match(r"^PT(?:(\d+)H)?(?:(\d+)M)?(?:([\d.]+)S)?$", raw.strip(), re.I)
    if not m:
        return None
    total = int(m.group(1) or 0) * 3600 + int(m.group(2) or 0) * 60 + float(m.group(3) or 0)
    return total if total > 0 else None


def _snap_reddit_height(raw_h: int, raw_w: int, filename: str) -> int:
    m = re.search(r"(?:CMAF|DASH)_(\d+)", filename, re.I)
    if m:
        num = int(m.group(1))
        if 100 <= num <= 2160:
            return num
    short = min(raw_w, raw_h) if raw_w > 0 and raw_h > 0 else raw_h
    for std in (2160, 1440, 1080, 720, 540, 480, 360, 270, 240, 220, 144):
        if abs(short - std) <= 16:
            return std
    return short if short > 0 else raw_h


def extract_reddit_fallback_sync(url_str: str, proxy_url: Optional[str] = None) -> dict[str, Any]:
    import html as html_mod
    import xml.etree.ElementTree as ET

    normalized = re.sub(
        r"^(https?://(?:www\.|old\.|new\.|m\.)?)(?:rxddit|vxreddit|ddreddit)\.com",
        r"\1reddit.com",
        url_str.strip(),
        flags=re.I,
    )
    parsed = urlparse(_assert_safe_reddit_url(normalized))
    host = (parsed.hostname or "").lower()

    post_id: Optional[str] = None
    subreddit_hint: Optional[str] = None
    direct_media_id: Optional[str] = None

    timeout = httpx.Timeout(connect=6.0, read=10.0, write=10.0, pool=6.0)
    with httpx.Client(proxy=proxy_url, timeout=timeout) as client:
        if host == "v.redd.it":
            segs = [s for s in parsed.path.split("/") if s]
            if segs:
                direct_media_id = segs[0]
                for ua in REDDIT_BOT_USER_AGENTS:
                    try:
                        resp, final_url = _fetch_reddit_with_safe_redirects(
                            client,
                            f"https://v.redd.it/{direct_media_id}",
                            {"User-Agent": ua, "Cookie": "over18=1"},
                        )
                        resp.close()
                        cm = re.search(r"/(?:r|user|u)/([^/]+)/comments/([a-z0-9]+)", final_url, re.I)
                        if cm:
                            subreddit_hint, post_id = cm.group(1), cm.group(2)
                            break
                        cm2 = re.search(r"/comments/([a-z0-9]+)", final_url, re.I)
                        if cm2:
                            post_id = cm2.group(1)
                            break
                    except Exception:
                        continue
        elif _is_allowed_host_or_subdomain(host, "redd.it") and host != "v.redd.it":
            segs = [s for s in parsed.path.split("/") if s]
            if segs and re.match(r"^[a-z0-9]+$", segs[0], re.I):
                post_id = segs[0]
        else:
            m_sub = re.search(r"/r/([^/]+)/comments/([a-z0-9]+)", parsed.path, re.I)
            if m_sub:
                subreddit_hint, post_id = m_sub.group(1), m_sub.group(2)
            else:
                m_c = re.search(r"/comments/([a-z0-9]+)", parsed.path, re.I)
                if m_c:
                    post_id = m_c.group(1)

        if not post_id and "/s/" in parsed.path:
            for ua in (*REDDIT_BOT_USER_AGENTS, DEFAULT_USER_AGENT):
                for try_host in ("old.reddit.com", "www.reddit.com", "embed.reddit.com"):
                    try:
                        q = f"?{parsed.query}" if parsed.query else ""
                        cand = f"https://{try_host}{parsed.path}{q}"
                        resp, final_url = _fetch_reddit_with_safe_redirects(
                            client,
                            cand,
                            {"User-Agent": ua, "Accept": "text/html,*/*;q=0.8", "Cookie": "over18=1"},
                        )
                        m_sub = re.search(r"/r/([^/]+)/comments/([a-z0-9]+)", final_url, re.I)
                        if m_sub:
                            subreddit_hint, post_id = m_sub.group(1), m_sub.group(2)
                            resp.close()
                            break
                        m_c = re.search(r"/comments/([a-z0-9]+)", final_url, re.I)
                        if m_c:
                            post_id = m_c.group(1)
                            resp.close()
                            break
                        if resp.status_code == 200:
                            body_text = resp.text
                            hm = re.search(
                                r"https?://(?:www|old)\.reddit\.com/r/([^/'\"&\s]+)/comments/([a-z0-9]+)",
                                body_text,
                                re.I,
                            )
                            if hm:
                                subreddit_hint, post_id = hm.group(1), hm.group(2)
                                break
                            hm2 = re.search(r"/comments/([a-z0-9]+)", body_text, re.I)
                            if hm2:
                                post_id = hm2.group(1)
                                break
                        resp.close()
                    except Exception:
                        continue
                if post_id:
                    break

        if not post_id and not direct_media_id:
            raise ValueError("Unable to locate the Reddit post ID. Please paste a valid Reddit video post URL.")

        post_data: Optional[dict[str, Any]] = None
        embed_media_id: Optional[str] = None
        embed_title: Optional[str] = None
        embed_thumb: Optional[str] = None
        embed_sub: Optional[str] = None

        if post_id:
            paths = (
                [f"/r/{subreddit_hint}/comments/{post_id}/.json?raw_json=1", f"/comments/{post_id}.json?raw_json=1"]
                if subreddit_hint
                else [f"/comments/{post_id}.json?raw_json=1"]
            )
            for ua in REDDIT_BOT_USER_AGENTS:
                for try_host in ("old.reddit.com", "www.reddit.com"):
                    for p in paths:
                        try:
                            resp, _ = _fetch_reddit_with_safe_redirects(
                                client,
                                f"https://{try_host}{p}",
                                {"User-Agent": ua, "Accept": "application/json", "Cookie": "over18=1"},
                            )
                            if resp.status_code == 200:
                                j = resp.json()
                                if isinstance(j, list) and j:
                                    children = ((j[0].get("data") or {}).get("children") or [])
                                    if children:
                                        child = children[0].get("data")
                                        if isinstance(child, dict):
                                            cross = child.get("crosspost_parent_list")
                                            post_data = cross[0] if isinstance(cross, list) and cross else child
                                            break
                        except Exception:
                            continue
                    if post_data:
                        break
                if post_data:
                    break

            if not post_data:
                try:
                    ares = client.get(
                        f"https://arctic-shift.photon-reddit.com/api/posts/ids?ids={quote(post_id)}",
                        headers={"User-Agent": DEFAULT_USER_AGENT, "Accept": "application/json"},
                    )
                    if ares.status_code == 200:
                        items = (ares.json() or {}).get("data") or []
                        if items and isinstance(items[0], dict):
                            cross = items[0].get("crosspost_parent_list")
                            post_data = cross[0] if isinstance(cross, list) and cross else items[0]
                except Exception:
                    pass

            known_sub = (
                subreddit_hint
                or (post_data.get("subreddit") if post_data else None)
                or ((post_data.get("subreddit_name_prefixed") or "").replace("r/", "", 1) if post_data else None)
            )
            existing_rv = (
                (post_data.get("secure_media") or {}).get("reddit_video")
                or (post_data.get("media") or {}).get("reddit_video")
                or ((post_data.get("preview") or {}).get("reddit_video_preview"))
            ) if post_data else None

            if known_sub and (not existing_rv or not existing_rv.get("fallback_url") or not post_data):
                try:
                    eres = client.get(
                        f"https://embed.reddit.com/r/{quote(known_sub)}/comments/{quote(post_id)}/",
                        headers={"User-Agent": DEFAULT_USER_AGENT},
                    )
                    if eres.status_code == 200:
                        eh = eres.text
                        em = re.search(r"https://v\.redd\.it/([a-z0-9]+)", eh, re.I)
                        if em:
                            embed_media_id = em.group(1)
                        tm = re.search(r'id="embed-title"[\s\S]*?<h1[^>]*>([\s\S]*?)</h1>', eh, re.I) or re.search(
                            r"<h1[^>]*>([\s\S]*?)</h1>", eh, re.I
                        )
                        if tm:
                            embed_title = html_mod.unescape(re.sub(r"<[^>]+>", "", tm.group(1))).strip()
                        pm = re.search(r'<shreddit-player[^>]*\bposter="([^"]+)"', eh, re.I)
                        if pm:
                            embed_thumb = html_mod.unescape(pm.group(1))
                        embed_sub = known_sub
                except Exception:
                    pass

        reddit_video = (
            (post_data.get("secure_media") or {}).get("reddit_video")
            or (post_data.get("media") or {}).get("reddit_video")
            or ((post_data.get("preview") or {}).get("reddit_video_preview"))
        ) if post_data else {}
        if not isinstance(reddit_video, dict):
            reddit_video = {}

        media_id = None
        for candidate_url in (
            reddit_video.get("fallback_url"),
            post_data.get("url") if post_data else None,
            post_data.get("url_overridden_by_dest") if post_data else None,
        ):
            if isinstance(candidate_url, str):
                mm = re.search(r"https?://v\.redd\.it/([a-z0-9]+)", candidate_url, re.I)
                if mm:
                    media_id = mm.group(1)
                    break
        media_id = media_id or embed_media_id or direct_media_id

        if not media_id:
            if not post_data and not embed_title:
                raise ValueError("Reddit post was not found or may have been deleted.")
            raise ValueError("No downloadable video stream was found in this Reddit post.")

        base_media = f"https://v.redd.it/{media_id}"
        video_streams: list[dict[str, Any]] = []
        audio_streams: list[dict[str, Any]] = []
        dur_seconds = reddit_video.get("duration")

        try:
            mpd_res = client.get(
                f"{base_media}/DASHPlaylist.mpd",
                headers={"User-Agent": DEFAULT_USER_AGENT, "Referer": "https://www.reddit.com/"},
            )
            if mpd_res.status_code == 200 and "<MPD" in mpd_res.text:
                root = ET.fromstring(mpd_res.text)
                if not dur_seconds:
                    dur_seconds = _parse_iso_duration_sec(root.attrib.get("mediaPresentationDuration"))
                ns = {"mpd": "urn:mpeg:dash:schema:mpd:2011"}
                for aset in root.findall(".//mpd:AdaptationSet", ns):
                    ctype = (aset.attrib.get("contentType") or "").lower()
                    for rep in aset.findall("mpd:Representation", ns):
                        bu = rep.find("mpd:BaseURL", ns)
                        if bu is None or not bu.text:
                            continue
                        rel = bu.text.strip()
                        if not rel or rel.startswith(("http://", "https://")) or ".." in rel:
                            continue
                        bw = int(rep.attrib.get("bandwidth") or 0)
                        codecs = rep.attrib.get("codecs") or ""
                        raw_h = int(rep.attrib.get("height") or 0)
                        raw_w = int(rep.attrib.get("width") or 0)
                        full_u = f"{base_media}/{rel.lstrip('/')}"
                        est_sz = int((bw * float(dur_seconds)) / 8) if dur_seconds and bw > 0 else None
                        if ctype == "audio" or (ctype != "video" and "audio" in rel.lower()):
                            audio_streams.append(
                                {
                                    "format_id": rel,
                                    "url": full_u,
                                    "ext": "m4a",
                                    "vcodec": "none",
                                    "acodec": codecs or "mp4a.40.2",
                                    "abr": bw / 1000.0 if bw else 128.0,
                                    "filesize": est_sz,
                                    "http_headers": {"Referer": "https://www.reddit.com/"},
                                }
                            )
                        elif ctype == "video" or raw_h > 0:
                            snapped = _snap_reddit_height(raw_h, raw_w, rel)
                            video_streams.append(
                                {
                                    "format_id": rel,
                                    "url": full_u,
                                    "ext": "mp4",
                                    "width": raw_w or None,
                                    "height": snapped,
                                    "vcodec": codecs or "avc1",
                                    "acodec": "none",
                                    "tbr": bw / 1000.0 if bw else 0.0,
                                    "filesize": est_sz,
                                    "http_headers": {"Referer": "https://www.reddit.com/"},
                                }
                            )
        except Exception:
            pass

        if not video_streams:
            for h in (1080, 720, 480, 360, 240):
                for prefix in ("CMAF", "DASH"):
                    cand_u = f"{base_media}/{prefix}_{h}.mp4?source=fallback"
                    try:
                        hres = client.head(
                            cand_u,
                            headers={"User-Agent": DEFAULT_USER_AGENT, "Referer": "https://www.reddit.com/"},
                        )
                        if hres.status_code < 400:
                            clen = hres.headers.get("content-length")
                            video_streams.append(
                                {
                                    "format_id": f"{prefix}_{h}",
                                    "url": cand_u,
                                    "ext": "mp4",
                                    "height": h,
                                    "vcodec": "avc1",
                                    "acodec": "none",
                                    "filesize": int(clen) if clen and clen.isdigit() else None,
                                    "http_headers": {"Referer": "https://www.reddit.com/"},
                                }
                            )
                            break
                    except Exception:
                        continue
            if not reddit_video.get("is_gif") and not audio_streams:
                for suffix in ("CMAF_AUDIO_128.mp4", "CMAF_AUDIO_64.mp4", "DASH_AUDIO_128.mp4", "DASH_AUDIO_64.mp4", "DASH_audio.mp4"):
                    aud_u = f"{base_media}/{suffix}"
                    try:
                        ares = client.head(
                            aud_u,
                            headers={"User-Agent": DEFAULT_USER_AGENT, "Referer": "https://www.reddit.com/"},
                        )
                        if ares.status_code < 400:
                            clen = ares.headers.get("content-length")
                            audio_streams.append(
                                {
                                    "format_id": suffix,
                                    "url": aud_u,
                                    "ext": "m4a",
                                    "vcodec": "none",
                                    "acodec": "mp4a.40.2",
                                    "abr": 128.0 if "128" in suffix else 64.0,
                                    "filesize": int(clen) if clen and clen.isdigit() else None,
                                    "http_headers": {"Referer": "https://www.reddit.com/"},
                                }
                            )
                            break
                    except Exception:
                        continue

        if not video_streams:
            raise ValueError("No downloadable video stream was found in this Reddit post.")

        video_streams.sort(key=lambda s: (int(s.get("height") or 0), float(s.get("tbr") or 0.0)), reverse=True)
        audio_streams.sort(key=lambda s: float(s.get("abr") or 0.0), reverse=True)
        best_audio = None if reddit_video.get("is_gif") else (audio_streams[0] if audio_streams else None)

        title = re.sub(
            r"\s+",
            " ",
            (post_data.get("title") if post_data else None) or embed_title or "Reddit Video",
        ).strip()[:160]
        sub_prefix = (
            (post_data.get("subreddit_name_prefixed") if post_data else None)
            or (f"r/{embed_sub}" if embed_sub else (f"r/{subreddit_hint}" if subreddit_hint else ""))
        )
        raw_author = post_data.get("author") if post_data else None
        author = f"u/{raw_author}{' • ' + sub_prefix if sub_prefix else ''}" if raw_author else (sub_prefix or "Reddit User")
        raw_thumb = (
            (((post_data.get("preview") or {}).get("images") or [{}])[0].get("source") or {}).get("url")
            if post_data
            else None
        ) or embed_thumb or (post_data.get("thumbnail") if post_data and str(post_data.get("thumbnail") or "").startswith("http") else "")
        thumbnail = html_mod.unescape(raw_thumb) if raw_thumb else ""
        duration = format_duration(dur_seconds)
        score = post_data.get("score") if post_data else None
        views = f"{int(score):,} upvotes" if isinstance(score, (int, float)) and score > 0 else "Public Video"

        seen_h: set[int] = set()
        dedup_videos: list[dict[str, Any]] = []
        for vs in video_streams:
            vh = int(vs.get("height") or 0)
            if vh > 0 and vh in seen_h:
                continue
            if vh > 0:
                seen_h.add(vh)
            dedup_videos.append(vs)

        quality_list: list[dict[str, Any]] = []
        resolved_entries: list[dict[str, Any]] = []

        for idx, vfmt in enumerate(dedup_videos[:6]):
            h = int(vfmt.get("height") or 720)
            q_label = f"{h}p Full HD" if h >= 1080 else (f"{h}p HD" if h >= 720 else (f"{h}p SD" if h >= 480 else f"{h}p"))
            q_id = f"{h}p" if h > 0 else f"sd_{idx}"
            v_bytes = vfmt.get("filesize") or 0
            a_bytes = (best_audio.get("filesize") or 0) if best_audio else 0
            size_str = format_filesize(v_bytes + a_bytes if v_bytes and a_bytes else v_bytes)

            if best_audio and FFMPEG_PATH and not PREFER_CLIENT_MERGE:
                token = register_merge_job(
                    original_url=url_str,
                    title=title,
                    height=h,
                    platform="reddit",
                    video_fmt=vfmt,
                    audio_fmt=best_audio,
                    out_ext="mp4",
                    info_headers={"Referer": "https://www.reddit.com/"},
                )
                dl_u = f"/api/merge?token={token}&dl=1"
                p_tok = register_proxy_job(
                    media_url=vfmt["url"],
                    title=title,
                    ext="mp4",
                    suffix=f"{h}p_preview",
                    proxy_url=None,
                    referer="https://www.reddit.com/",
                    http_headers=vfmt.get("http_headers"),
                    original_url=url_str,
                    platform="reddit",
                )
                prev_u = f"/api/proxy?token={p_tok}&dl=0"
                q_item = {
                    "id": q_id,
                    "quality": q_label,
                    "label": q_label,
                    "sublabel": f"{size_str or 'HD Video + Audio'} • Video + Audio",
                    "url": prev_u,
                    "downloadUrl": dl_u,
                    "qualityLabel": q_label,
                    "format": "MP4",
                    "badge": q_label,
                    "requiresClientMerge": False,
                }
                resolved_entries.append({"label": q_label, "url": prev_u, "downloadUrl": dl_u, "size": size_str, "requiresClientMerge": False})
            elif best_audio:
                v_tok = register_proxy_job(
                    media_url=vfmt["url"],
                    title=title,
                    ext="mp4",
                    suffix=f"{h}p_video",
                    proxy_url=None,
                    referer="https://www.reddit.com/",
                    http_headers=vfmt.get("http_headers"),
                    original_url=url_str,
                    platform="reddit",
                )
                a_tok = register_proxy_job(
                    media_url=best_audio["url"],
                    title=title,
                    ext="m4a",
                    suffix="audio",
                    proxy_url=None,
                    referer="https://www.reddit.com/",
                    http_headers=best_audio.get("http_headers"),
                    original_url=url_str,
                    platform="reddit",
                    is_audio=True,
                )
                v_u = f"/api/proxy?token={v_tok}&dl=0"
                a_u = f"/api/proxy?token={a_tok}&dl=0"
                q_item = {
                    "id": q_id,
                    "quality": q_label,
                    "label": q_label,
                    "sublabel": f"{size_str or 'HD Video + Audio'} • Video + Audio",
                    "url": v_u,
                    "downloadUrl": v_u,
                    "qualityLabel": q_label,
                    "format": "MP4",
                    "badge": q_label,
                    "requiresClientMerge": True,
                    "videoUrl": v_u,
                    "audioUrl": a_u,
                    "videoProxyUrl": v_u,
                    "audioProxyUrl": a_u,
                    "vcodec": vfmt.get("vcodec") or "avc1",
                    "acodec": best_audio.get("acodec") or "mp4a",
                    "videoExt": "mp4",
                    "audioExt": "m4a",
                }
                resolved_entries.append({**q_item, "size": size_str})
            else:
                p_tok = register_proxy_job(
                    media_url=vfmt["url"],
                    title=title,
                    ext="mp4",
                    suffix=f"{h}p",
                    proxy_url=None,
                    referer="https://www.reddit.com/",
                    http_headers=vfmt.get("http_headers"),
                    original_url=url_str,
                    platform="reddit",
                )
                prev_u = f"/api/proxy?token={p_tok}&dl=0"
                dl_u = f"/api/proxy?token={p_tok}&dl=1"
                q_item = {
                    "id": q_id,
                    "quality": q_label,
                    "label": q_label,
                    "sublabel": f"{size_str or 'Direct MP4'} • Direct MP4",
                    "url": prev_u,
                    "downloadUrl": dl_u,
                    "qualityLabel": q_label,
                    "format": "MP4",
                    "badge": q_label,
                    "requiresClientMerge": False,
                }
                resolved_entries.append({"label": q_label, "url": prev_u, "downloadUrl": dl_u, "size": size_str, "requiresClientMerge": False})

            quality_list.append(q_item)

        audio_prev_u: Optional[str] = None
        audio_dl_u: Optional[str] = None
        if best_audio:
            a_tok = register_proxy_job(
                media_url=best_audio["url"],
                title=title,
                ext="m4a",
                suffix="audio",
                proxy_url=None,
                referer="https://www.reddit.com/",
                http_headers=best_audio.get("http_headers"),
                original_url=url_str,
                platform="reddit",
                is_audio=True,
            )
            audio_prev_u = f"/api/proxy?token={a_tok}&dl=0"
            audio_dl_u = f"/api/proxy?token={a_tok}&dl=1"
            a_size = format_filesize(best_audio.get("filesize")) or "Direct Audio"
            quality_list.append(
                {
                    "id": "audio",
                    "quality": "Audio",
                    "label": "M4A - Audio Only",
                    "sublabel": f"{a_size} • High Quality Audio",
                    "url": audio_prev_u,
                    "downloadUrl": audio_dl_u,
                    "qualityLabel": "M4A Audio Only",
                    "format": "M4A",
                    "badge": "AUDIO",
                    "requiresClientMerge": False,
                }
            )

        hd_e = resolved_entries[0]
        sd_e = resolved_entries[1] if len(resolved_entries) > 1 else None
        qualities: dict[str, Any] = {
            "hd": {
                "quality": hd_e.get("qualityLabel") or hd_e.get("label") or "HD",
                "url": hd_e["url"],
                "downloadUrl": hd_e["downloadUrl"],
                "size": hd_e.get("size") or "HD",
                "format": "MP4",
                "requiresClientMerge": bool(hd_e.get("requiresClientMerge")),
                **({k: hd_e[k] for k in ("videoUrl", "audioUrl", "videoProxyUrl", "audioProxyUrl", "vcodec", "acodec", "videoExt", "audioExt") if k in hd_e}),
            }
        }
        if sd_e:
            qualities["sd"] = {
                "quality": sd_e.get("qualityLabel") or sd_e.get("label") or "SD",
                "url": sd_e["url"],
                "downloadUrl": sd_e["downloadUrl"],
                "size": sd_e.get("size") or "SD",
                "format": "MP4",
                "requiresClientMerge": bool(sd_e.get("requiresClientMerge")),
                **({k: sd_e[k] for k in ("videoUrl", "audioUrl", "videoProxyUrl", "audioProxyUrl", "vcodec", "acodec", "videoExt", "audioExt") if k in sd_e}),
            }
        if audio_prev_u and audio_dl_u:
            qualities["audio"] = {
                "quality": "M4A Audio",
                "url": audio_prev_u,
                "downloadUrl": audio_dl_u,
                "size": format_filesize(best_audio.get("filesize")) if best_audio else "Audio Track",
                "format": "M4A",
                "requiresClientMerge": False,
            }

        return {
            "id": f"reddit_{post_id or media_id}",
            "originalUrl": url_str,
            "title": title,
            "author": author,
            "views": views,
            "duration": duration,
            "thumbnail": thumbnail,
            "platform": "Reddit",
            "isSingleQuality": False,
            "previewUrl": hd_e["url"],
            "bestVideoUrl": hd_e.get("videoUrl") or hd_e["downloadUrl"],
            "bestAudioUrl": audio_dl_u,
            "qualityList": quality_list,
            "qualities": qualities,
        }


_IG_RESERVED_PATHS = {
    "p",
    "reel",
    "reels",
    "tv",
    "stories",
    "story",
    "s",
    "explore",
    "accounts",
    "direct",
    "about",
    "legal",
    "developer",
    "developers",
    "help",
    "privacy",
    "terms",
    "press",
    "api",
    "graphql",
    "directory",
    "download",
    "challenge",
    "emails",
    "web",
    "nametag",
    "ar",
    "topics",
    "audio",
}


def _parse_instagram_cookie_map(raw_cookies: Optional[str]) -> dict[str, str]:
    jar: dict[str, str] = {}
    if not raw_cookies or not raw_cookies.strip():
        return jar
    lines = raw_cookies.splitlines()
    looks_netscape = "# Netscape" in raw_cookies or any(
        (t := line.strip()) and not t.startswith("#") and len(t.split("\t")) >= 7
        for line in lines
    )
    if looks_netscape:
        for line in lines:
            trimmed = line.strip()
            if not trimmed:
                continue
            normalized = (
                trimmed[len("#HttpOnly_"):]
                if trimmed.startswith("#HttpOnly_")
                else ("" if trimmed.startswith("#") else trimmed)
            )
            if not normalized:
                continue
            parts = normalized.split("\t")
            if len(parts) >= 7:
                domain = parts[0].lower()
                if "instagram" in domain or "instagr.am" in domain:
                    name = _sanitize_header_value(parts[5], 128)
                    val = _sanitize_header_value("\t".join(parts[6:]), 2048)
                    if name and val and not re.search(r"[;\s]", name):
                        jar[name] = val
    else:
        cleaned = re.sub(r"[\r\n]+", "; ", raw_cookies)
        for pair in cleaned.split(";"):
            if "=" not in pair:
                continue
            name_raw, val_raw = pair.split("=", 1)
            name = _sanitize_header_value(name_raw, 128)
            val = _sanitize_header_value(val_raw, 2048)
            if name and val and name.lower() != "cookie" and not re.search(r"[;\s]", name):
                jar[name] = val
    return jar


def _is_allowed_instagram_host(hostname: str) -> bool:
    host = hostname.lower().rstrip(".")
    return any(_is_allowed_host_or_subdomain(host, d) for d in ("instagram.com", "instagr.am"))


def _is_allowed_instagram_cdn_url(raw_url: str) -> bool:
    try:
        parsed = urlparse(raw_url)
        if parsed.scheme != "https" or parsed.username or parsed.password:
            return False
        host = (parsed.hostname or "").lower().rstrip(".")
        return any(
            _is_allowed_host_or_subdomain(host, d)
            for d in ("cdninstagram.com", "fbcdn.net")
        )
    except Exception:
        return False


def _is_login_wall_url(url_str: str) -> bool:
    lower = url_str.lower()
    return "/accounts/login" in lower or "/challenge/" in lower


_IG_HTML_MAX_BYTES = 2 * 1024 * 1024
_IG_DEFAULT_AVATAR_MARKERS = (
    "/rsrc.php/",
    "/static/images/",
    "instagram_logo",
    "44884218_345707102825519",
    "464760996_1254146839119862",
    "default_profile",
    "anonymous_profile",
    "ig_cache_key=anonymous",
)


def _infer_ig_image_ext(url_str: str) -> str:
    try:
        pathname = urlparse(url_str).path.lower()
        if pathname.endswith(".png"):
            return "png"
        if pathname.endswith(".webp"):
            return "webp"
        if pathname.endswith(".avif"):
            return "avif"
        if pathname.endswith(".jpeg"):
            return "jpg"
    except Exception:
        pass
    return "jpg"


def _mask_proxy_for_log(proxy_url: Optional[str]) -> str:
    if not proxy_url:
        return "direct"
    try:
        parsed = urlparse(proxy_url)
        host = parsed.hostname or "unknown"
        port = f":{parsed.port}" if parsed.port else ""
        return f"{parsed.scheme}://{host}{port}"
    except Exception:
        return "proxy"


def _infer_ig_dp_dims_from_url(url_str: str) -> tuple[Optional[int], Optional[int]]:
    match = re.search(r"(?:^|[/_])(?:s|p)(\d{2,4})x(\d{2,4})(?:[/_?]|$)", url_str)
    if match:
        w, h = int(match.group(1)), int(match.group(2))
        if 16 <= w <= 4096 and 16 <= h <= 4096:
            return w, h
    return None, None


def _pick_best_ig_dp(user: dict[str, Any]) -> Optional[dict[str, Any]]:
    if not isinstance(user, dict) or bool(user.get("has_anonymous_profile_picture")):
        return None
    candidates: list[dict[str, Any]] = []

    def _add_candidate(url: str, w: Optional[int], h: Optional[int], source_rank: int) -> None:
        if not _is_valid_real_ig_dp_url(url):
            return
        inf_w, inf_h = _infer_ig_dp_dims_from_url(url)
        eff_w = w if (w and w > 0) else inf_w
        eff_h = h if (h and h > 0) else inf_h
        if eff_w and eff_h:
            score = eff_w * eff_h
        elif source_rank >= 3:
            # Uncropped hd_profile_pic_url_info without sNxN resize path is full-size original (typically 1080x1080)
            score = 1080 * 1080
        elif source_rank == 2:
            score = 480 * 480
        else:
            score = 150 * 150
        candidates.append({
            "url": url,
            "width": eff_w,
            "height": eff_h,
            "_score": score,
            "_rank": source_rank,
        })

    hd_info = user.get("hd_profile_pic_url_info")
    if isinstance(hd_info, dict) and isinstance(hd_info.get("url"), str):
        _add_candidate(
            hd_info["url"],
            int(hd_info.get("width") or 0) or None,
            int(hd_info.get("height") or 0) or None,
            source_rank=3,
        )
    hd_versions = user.get("hd_profile_pic_versions")
    if isinstance(hd_versions, list):
        for v in hd_versions:
            if isinstance(v, dict) and isinstance(v.get("url"), str):
                _add_candidate(
                    v["url"],
                    int(v.get("width") or 0) or None,
                    int(v.get("height") or 0) or None,
                    source_rank=3,
                )
    val_hd = user.get("profile_pic_url_hd")
    if isinstance(val_hd, str):
        _add_candidate(val_hd, None, None, source_rank=2)
    val_std = user.get("profile_pic_url")
    if isinstance(val_std, str):
        _add_candidate(val_std, None, None, source_rank=1)

    if not candidates:
        return None
    candidates.sort(key=lambda c: (c["_score"], c["_rank"]), reverse=True)
    best = candidates[0]
    return {"url": best["url"], "width": best["width"], "height": best["height"]}


def _ig_dp_quality_score(user: Optional[dict[str, Any]]) -> int:
    if not isinstance(user, dict):
        return 0
    best = _pick_best_ig_dp(user)
    if not best:
        return 0
    if best.get("width") and best.get("height"):
        return int(best["width"]) * int(best["height"])
    if isinstance(user.get("hd_profile_pic_url_info"), dict) or isinstance(user.get("hd_profile_pic_versions"), list):
        return 1080 * 1080
    if user.get("profile_pic_url_hd"):
        return 480 * 480
    return 150 * 150


def _merge_ig_user_metadata(primary: dict[str, Any], fallback: Optional[dict[str, Any]]) -> dict[str, Any]:
    if not isinstance(fallback, dict):
        return primary
    merged = dict(primary)
    for key in (
        "username",
        "full_name",
        "biography",
        "is_private",
        "is_verified",
        "edge_followed_by",
        "edge_follow",
        "edge_owner_to_timeline_media",
        "follower_count",
        "following_count",
        "media_count",
        "id",
        "pk",
    ):
        cur = merged.get(key)
        fb = fallback.get(key)
        if fb is not None and (cur is None or cur == ""):
            merged[key] = fb
    return merged
_IG_SCRIPT_JSON_RE = re.compile(
    r"""<script\b[^>]*type\s*=\s*["']application/json["'][^>]*>(.*?)</script>""",
    re.IGNORECASE | re.DOTALL,
)
_IG_META_TAG_RE = re.compile(r"<meta\s+[^>]{1,600}>", re.IGNORECASE)
_IG_META_PROP_RE = re.compile(
    r"""(?:property|name)\s*=\s*["']([^"']{1,64})["']""", re.IGNORECASE
)
_IG_META_CONTENT_RE = re.compile(
    r"""content\s*=\s*["']([^"']{1,2048})["']""", re.IGNORECASE
)
_IG_JSON_HD_PIC_RE = re.compile(
    r'\\?"profile_pic_url_hd\\?"\s*:\s*\\?"(https:[^"\\]*(?:\\(?!")[^"\\]*){0,200})\\?"'
)
_IG_JSON_HD_INFO_RE = re.compile(
    r'\\?"hd_profile_pic_url_info\\?"\s*:\s*\{[^{}]{0,120}\\?"url\\?"\s*:\s*\\?"(https:[^"\\]*(?:\\(?!")[^"\\]*){0,200})\\?"'
)
_IG_JSON_PIC_RE = re.compile(
    r'\\?"profile_pic_url\\?"\s*:\s*\\?"(https:[^"\\]*(?:\\(?!")[^"\\]*){0,200})\\?"'
)


def _unescape_ig_url(raw_url: str) -> str:
    cleaned = raw_url.strip()
    cleaned = cleaned.replace("\\\\/", "/").replace("\\/", "/")
    cleaned = cleaned.replace("\\u0026", "&").replace("\\u0025", "%")
    cleaned = cleaned.replace("\\u003d", "=").replace("\\u003D", "=")
    cleaned = cleaned.replace("\\u003f", "?").replace("\\u003F", "?")
    cleaned = html_lib.unescape(cleaned)
    return cleaned.strip()


def _is_valid_real_ig_dp_url(raw_url: str) -> bool:
    if not _is_allowed_instagram_cdn_url(raw_url):
        return False
    parsed = urlparse(raw_url)
    host = (parsed.hostname or "").lower().rstrip(".")
    # Instagram serves default logos & static assets from static.cdninstagram.com
    if host == "static.cdninstagram.com" or host.endswith(".static.cdninstagram.com"):
        return False
    lower_url = raw_url.lower()
    if any(marker in lower_url for marker in _IG_DEFAULT_AVATAR_MARKERS):
        return False
    return True


def _extract_ig_meta_tags(page_html: str) -> dict[str, str]:
    tags: dict[str, str] = {}
    for match in _IG_META_TAG_RE.finditer(page_html):
        tag = match.group(0)
        prop_m = _IG_META_PROP_RE.search(tag)
        if not prop_m:
            continue
        prop_name = prop_m.group(1).strip().lower()
        if prop_name not in ("og:image", "og:title", "og:url", "twitter:image", "description"):
            continue
        content_m = _IG_META_CONTENT_RE.search(tag)
        if content_m and prop_name not in tags:
            tags[prop_name] = html_lib.unescape(content_m.group(1).strip())
    return tags


def _find_ig_user_node_in_json(node: Any, target_lower: str) -> Optional[dict[str, Any]]:
    """Recursively locate the highest-resolution user dict whose username strictly matches target_lower."""
    stack: list[Any] = [node]
    seen_ids: set[int] = set()
    best_match: Optional[dict[str, Any]] = None
    best_score = -1

    while stack:
        curr = stack.pop()
        obj_id = id(curr)
        if obj_id in seen_ids:
            continue
        seen_ids.add(obj_id)

        if isinstance(curr, dict):
            uname = curr.get("username")
            if isinstance(uname, str) and uname.strip().lower() == target_lower:
                has_pic_key = any(
                    k in curr
                    for k in (
                        "hd_profile_pic_url_info",
                        "hd_profile_pic_versions",
                        "profile_pic_url_hd",
                        "profile_pic_url",
                        "has_anonymous_profile_picture",
                    )
                )
                if has_pic_key:
                    score = _ig_dp_quality_score(curr)
                    if score > best_score:
                        best_score = score
                        best_match = curr
                    elif best_match is None:
                        best_match = curr
            for k, v in curr.items():
                # Skip viewer/logged-in user objects unless their username actually matched above
                if k in ("viewer", "PolarisViewer", "CurrentUserInitialData"):
                    continue
                if isinstance(v, (dict, list)):
                    stack.append(v)
        elif isinstance(curr, list):
            for item in curr:
                if isinstance(item, (dict, list)):
                    stack.append(item)
    return best_match


def _meta_tags_confirm_target_user(meta_tags: dict[str, str], username: str) -> bool:
    target_lower = username.lower()
    og_title = (meta_tags.get("og:title") or "").strip().lower()
    og_url = (meta_tags.get("og:url") or "").strip().lower()
    desc = (meta_tags.get("description") or "").strip().lower()

    if og_title in ("instagram", "login", "login • instagram"):
        return False
    if f"(@{target_lower})" in og_title or f"@{target_lower}" in og_title:
        return True
    if f"@{target_lower}" in desc:
        return True
    if og_url:
        try:
            segs = [s for s in urlparse(og_url).path.split("/") if s]
            if segs and segs[0].lstrip("@").lower() == target_lower:
                return True
        except Exception:
            pass
    return False


def _extract_ig_dp_from_html(page_html: str, username: str) -> Optional[dict[str, Any]]:
    if not page_html:
        return None
    snippet = page_html[:_IG_HTML_MAX_BYTES]
    target_lower = username.lower()

    # 1. Strictly match target user node across ALL embedded application/json <script> tags and keep highest-res
    best_script_user: Optional[dict[str, Any]] = None
    best_script_score = -1
    for script_match in _IG_SCRIPT_JSON_RE.finditer(snippet):
        raw_json = script_match.group(1).strip()
        if not raw_json or target_lower not in raw_json.lower():
            continue
        try:
            parsed_json = json.loads(raw_json)
        except Exception:
            continue
        matched_user = _find_ig_user_node_in_json(parsed_json, target_lower)
        if matched_user:
            score = _ig_dp_quality_score(matched_user)
            if score > best_script_score:
                best_script_score = score
                best_script_user = matched_user
            if _has_hd_ig_pic(matched_user):
                return matched_user
    if best_script_user and _has_hd_ig_pic(best_script_user):
        return best_script_user

    # 2. Target-scoped window regex around exact "username":"<target>" (never matches PolarisViewer)
    uname_re = re.compile(
        r'\\?"username\\?"\s*:\s*\\?"' + re.escape(username) + r'\\?"',
        re.IGNORECASE,
    )
    pic_url: Optional[str] = None
    best_regex_score = -1
    for u_match in uname_re.finditer(snippet):
        win_start = max(0, u_match.start() - 1200)
        win_end = min(len(snippet), u_match.end() + 2500)
        window = snippet[win_start:win_end]
        # Avoid bleeding into a neighboring user's JSON block
        rel_pos = u_match.start() - win_start
        prev_u = list(re.finditer(r'\\?"username\\?"\s*:', window[:rel_pos]))
        if prev_u:
            window = window[prev_u[-1].end():]
            rel_pos = len(window) - (win_end - u_match.start())
        next_u = re.search(r'\\?"username\\?"\s*:', window[max(0, rel_pos + len(u_match.group(0))):])
        if next_u:
            window = window[: max(0, rel_pos + len(u_match.group(0))) + next_u.start()]

        if re.search(r'\\?"has_anonymous_profile_picture\\?"\s*:\s*true', window, re.IGNORECASE):
            if best_regex_score < 0 and best_script_user is None:
                best_script_user = {"username": username, "has_anonymous_profile_picture": True}
            continue
        for idx_p, pattern in enumerate((_IG_JSON_HD_PIC_RE, _IG_JSON_HD_INFO_RE, _IG_JSON_PIC_RE)):
            match = pattern.search(window)
            if match:
                candidate = _unescape_ig_url(match.group(1))
                if _is_valid_real_ig_dp_url(candidate):
                    inf_w, inf_h = _infer_ig_dp_dims_from_url(candidate)
                    cand_score = (inf_w * inf_h) if (inf_w and inf_h) else (1080 * 1080 if idx_p == 1 else (480 * 480 if idx_p == 0 else 150 * 150))
                    if cand_score > best_regex_score:
                        best_regex_score = cand_score
                        pic_url = candidate
                    break
        if best_regex_score >= 640 * 640:
            break

    # 3. OpenGraph meta fallback whenever og:title / og:url confirms the page belongs to @username
    # Always compare against any lower-res script/regex match (e.g. 150x150 JSON vs 320x320/640x640 og:image)
    meta_tags = _extract_ig_meta_tags(snippet)
    meta_pic_url: Optional[str] = None
    meta_pic_score = -1
    if _meta_tags_confirm_target_user(meta_tags, username):
        for meta_key in ("og:image", "twitter:image"):
            raw_meta_url = meta_tags.get(meta_key)
            if not raw_meta_url:
                continue
            candidate = _unescape_ig_url(raw_meta_url)
            if _is_valid_real_ig_dp_url(candidate):
                inf_w, inf_h = _infer_ig_dp_dims_from_url(candidate)
                # Unknown-dimension og:image on Instagram profile pages is typically larger than 150x150 thumbnails
                cand_score = (inf_w * inf_h) if (inf_w and inf_h) else (320 * 320)
                if cand_score > meta_pic_score:
                    meta_pic_score = cand_score
                    meta_pic_url = candidate
                break

    best_alt_url: Optional[str] = None
    best_alt_score = -1
    if pic_url and best_regex_score >= meta_pic_score:
        best_alt_url = pic_url
        best_alt_score = best_regex_score
    elif meta_pic_url:
        best_alt_url = meta_pic_url
        best_alt_score = meta_pic_score

    if best_script_user and best_script_score > 0 and best_script_score >= best_alt_score:
        return best_script_user

    if not best_alt_url:
        return best_script_user

    full_name = ""
    og_title = meta_tags.get("og:title", "")
    if og_title:
        # e.g. "Cristiano Ronaldo (@cristiano) • Instagram photos and videos"
        title_part = og_title.split("•", 1)[0].strip()
        title_part = re.sub(r"\s*\(@[A-Za-z0-9._]+\)\s*$", "", title_part).strip()
        if title_part and title_part.lower() not in ("instagram", "login"):
            full_name = title_part

    alt_user: dict[str, Any] = {
        "username": username,
        "full_name": full_name,
        "biography": "",
        "is_private": False,
        "is_verified": False,
        "profile_pic_url_hd": best_alt_url,
    }
    if best_script_user:
        return _merge_ig_user_metadata(alt_user, best_script_user)
    return alt_user


_IG_ANDROID_UA = (
    "Instagram 317.0.0.34.109 Android "
    "(33/13; 420dpi; 1080x2400; samsung; SM-S918B; dm3q; qcom; en_US; 567890123)"
)
_IG_CRAWLER_UA = "facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)"
_IG_GQL_PROFILE_DOC_IDS = (
    "28717443601247930",
    "26762473490008061",
)
_IG_JSON_UID_PATTERNS = (
    re.compile(r'\\?"profile_id\\?"\s*:\s*\\?"(\d{4,20})\\?"'),
    re.compile(r'\\?"target_id\\?"\s*:\s*\\?"(\d{4,20})\\?"'),
    re.compile(r'\\?"user_id\\?"\s*:\s*\\?"(\d{4,20})\\?"'),
    re.compile(r'"profilePage_(\d{4,20})"'),
)
_IG_LSD_RE = re.compile(r'"LSD"\s*,\s*\[\]\s*,\s*\{\s*"token"\s*:\s*"([^"]{6,120})"')
_IG_LSD_ALT_RE = re.compile(r'"lsd"\s*:\s*"([^"]{6,120})"')
_IG_DTSG_RE = re.compile(r'"DTSG(?:Initial|Init)Data"\s*,\s*\[\]\s*,\s*\{\s*"token"\s*:\s*"([^"]{6,240})"')
_IG_APP_ID_RE = re.compile(r'"appId"\s*:\s*"(\d{10,20})"')
_IG_DYNAMIC_PROFILE_DOC_ID_RE = re.compile(
    r'PolarisProfilePageContentQuery.{0,120}?"(\d{14,22})"'
)


def _extract_ig_user_id_from_html(page_html: str) -> Optional[str]:
    if not page_html:
        return None
    snippet = page_html[:_IG_HTML_MAX_BYTES]
    for pattern in _IG_JSON_UID_PATTERNS:
        m = pattern.search(snippet)
        if m:
            return m.group(1)
    return None


def _extract_ig_gql_tokens_from_html(page_html: str) -> dict[str, str]:
    tokens: dict[str, str] = {}
    if not page_html:
        return tokens
    snippet = page_html[:_IG_HTML_MAX_BYTES]
    lsd_m = _IG_LSD_RE.search(snippet) or _IG_LSD_ALT_RE.search(snippet)
    if lsd_m:
        tokens["lsd"] = lsd_m.group(1)
    dtsg_m = _IG_DTSG_RE.search(snippet)
    if dtsg_m:
        tokens["fb_dtsg"] = dtsg_m.group(1)
    app_m = _IG_APP_ID_RE.search(snippet)
    if app_m:
        tokens["app_id"] = app_m.group(1)
    doc_m = _IG_DYNAMIC_PROFILE_DOC_ID_RE.search(snippet)
    if doc_m:
        tokens["doc_id"] = doc_m.group(1)
    return tokens


def _html_looks_like_login_wall(page_html: str, username: Optional[str] = None) -> bool:
    if not page_html:
        return False
    lower = page_html[:_IG_HTML_MAX_BYTES].lower()
    if "<title>login" in lower or ("<title>instagram</title>" in lower and "loginform" in lower):
        return True
    if "accounts/login/?next=" in lower and (not username or f"@{username.lower()}" not in lower):
        return True
    if "<title>instagram</title>" in lower and username and f"@{username.lower()}" not in lower and "profile_id" not in lower and "profilepage_" not in lower:
        return True
    return False


def _html_looks_like_page_missing(page_html: str) -> bool:
    if not page_html:
        return False
    lower = page_html[:_IG_HTML_MAX_BYTES].lower()
    return (
        "sorry, this page isn't available" in lower
        or "sorry, this page isn&#039;t available" in lower
        or "sorry, this page isn\\u0027t available" in lower
        or "the link you followed may be broken" in lower
        or "this page may have been removed" in lower
    )


def _load_instagram_cookies(payload_cookies: Optional[str]) -> tuple[dict[str, str], str]:
    """Load Instagram cookies from request payload, falling back to VPS ACTIVE_COOKIE_FILE."""
    payload_map = _parse_instagram_cookie_map(payload_cookies)
    if payload_map.get("sessionid"):
        return payload_map, "cms"

    file_map: dict[str, str] = {}
    if ACTIVE_COOKIE_FILE and os.path.exists(ACTIVE_COOKIE_FILE):
        try:
            with open(ACTIVE_COOKIE_FILE, "r", encoding="utf-8", errors="ignore") as f:
                file_map = _parse_instagram_cookie_map(f.read())
        except OSError:
            file_map = {}

    if file_map.get("sessionid"):
        merged = dict(payload_map)
        merged.update(file_map)
        return merged, "vps_file"

    if payload_map:
        return payload_map, "cms_no_session"
    if file_map:
        return file_map, "vps_file_no_session"
    return {}, "none"


def _response_body_looks_like_login(body: dict[str, Any]) -> bool:
    msg = str(body.get("message") or "").lower()
    title = str(body.get("error_title") or "").lower()
    return (
        "login_required" in msg
        or "checkpoint_required" in msg
        or "useragent mismatch" in msg
        or "logged out" in title
        or (str(body.get("status") or "").lower() == "fail" and bool(body.get("require_login")))
    )


def _summarize_ig_cookie_flags(cookie_map: dict[str, str]) -> str:
    keys = ("sessionid", "csrftoken", "ds_user_id", "mid", "ig_did", "rur")
    present = [k for k in keys if cookie_map.get(k)]
    return f"n={len(cookie_map)}[{','.join(present) or 'none'}]"


def _summarize_ig_api_reason(res: Any) -> str:
    """Return a short non-secret diagnostic reason from an Instagram HTTP response."""
    ctype = (res.headers.get("content-type") or "").lower()
    if "json" not in ctype:
        short_ct = ctype.split(";", 1)[0].strip() or "none"
        return f"ct={short_ct[:24]}"
    try:
        body = res.json()
    except Exception:
        return "bad_json"
    if not isinstance(body, dict):
        return "json_non_dict"
    msg = body.get("message") or body.get("error_title") or body.get("error_type")
    if msg:
        clean = re.sub(r"[^A-Za-z0-9_.\- /]+", "", str(msg)).strip().replace(" ", "_")
        if clean:
            return clean[:48]
    status_val = body.get("status")
    if isinstance(status_val, str) and status_val.lower() == "fail":
        if body.get("require_login"):
            return "fail_require_login"
        return "fail"
    data_part = body.get("data")
    if isinstance(data_part, dict) and "user" in data_part and not data_part.get("user"):
        return "user_null"
    return "ok_no_user"


def _fmt_ig_dim(user: Optional[dict[str, Any]]) -> str:
    if not isinstance(user, dict):
        return "none"
    best = _pick_best_ig_dp(user)
    if not best:
        return "default"
    return f"{best.get('width')}x{best.get('height')}"


def _has_hd_ig_pic(user: Optional[dict[str, Any]]) -> bool:
    if not isinstance(user, dict) or bool(user.get("has_anonymous_profile_picture")):
        return False
    best = _pick_best_ig_dp(user)
    if not best:
        return False
    if best.get("width") and best.get("height"):
        return int(best["width"]) >= 640 and int(best["height"]) >= 640
    hd_info = user.get("hd_profile_pic_url_info")
    if isinstance(hd_info, dict) and isinstance(hd_info.get("url"), str) and _is_valid_real_ig_dp_url(hd_info["url"]):
        inf_w, _ = _infer_ig_dp_dims_from_url(hd_info["url"])
        return inf_w is None or inf_w >= 640
    hd_versions = user.get("hd_profile_pic_versions")
    if isinstance(hd_versions, list):
        for v in hd_versions:
            if isinstance(v, dict) and isinstance(v.get("url"), str) and _is_valid_real_ig_dp_url(v["url"]):
                w = int(v.get("width") or 0)
                if w >= 640:
                    return True
    return False


async def _fetch_ig_profile_with_safe_redirects(
    client: Any,
    initial_url: str,
    headers: dict[str, str],
    max_redirects: int = 4,
) -> tuple[Any, str]:
    current_url = initial_url
    for hop in range(max_redirects + 1):
        parsed = urlparse(current_url)
        if parsed.scheme not in ("http", "https") or parsed.username or parsed.password:
            raise ValueError("Invalid redirect target.")
        if not _is_allowed_instagram_host(parsed.hostname or ""):
            raise ValueError("Blocked non-Instagram redirect target.")

        res = await client.get(current_url, headers=headers, allow_redirects=False)
        if 300 <= res.status_code < 400:
            location = res.headers.get("location")
            if not location or hop == max_redirects:
                return res, (urljoin(current_url, location) if location else current_url)
            next_url = urljoin(current_url, location)
            if _is_login_wall_url(next_url):
                return res, next_url
            current_url = next_url
            continue
        return res, current_url
    raise ValueError("Too many redirects from Instagram.")


async def _fetch_ig_mobile_api_user(
    *,
    proxy_url: Optional[str],
    endpoints: list[tuple[str, str]],
    cookie_header: str,
    csrf: Optional[str],
    target_lower: str,
    trace: Optional[list[str]] = None,
) -> tuple[Optional[dict[str, Any]], str, int, bool, bool, bool]:
    """
    Query Instagram's mobile i.instagram.com endpoints using a clean httpx client
    WITHOUT Chrome impersonation/sec-ch-ua headers so i.instagram.com returns
    full 1080x1080 hd_profile_pic_url_info instead of web-capped 320x320 thumbnails.
    """
    base_mobile_headers = {
        "User-Agent": _IG_ANDROID_UA,
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "X-IG-Connection-Type": "WIFI",
        "X-IG-Capabilities": "3brTv10=",
    }
    header_variants: list[tuple[str, dict[str, str]]] = []
    if cookie_header:
        h_android = {**base_mobile_headers, "x-ig-app-id": "567067343352427", "Cookie": cookie_header}
        if csrf:
            h_android["X-CSRFToken"] = csrf
        header_variants.append(("android_cookie", h_android))

        h_webid = {**base_mobile_headers, "x-ig-app-id": "936619743392459", "Cookie": cookie_header}
        if csrf:
            h_webid["X-CSRFToken"] = csrf
        header_variants.append(("webid_cookie", h_webid))

    header_variants.append(("anon_mobile", {**base_mobile_headers, "x-ig-app-id": "567067343352427"}))

    best_user: Optional[dict[str, Any]] = None
    best_ep = "none"
    best_score = 0
    last_status = 0
    hit_429 = False
    saw_login = False
    saw_default = False

    timeout_cfg = httpx.Timeout(connect=5.0, read=7.0, write=5.0, pool=5.0)
    async with httpx.AsyncClient(
        proxy=proxy_url,
        timeout=timeout_cfg,
        follow_redirects=False,
        verify=True,
    ) as m_client:
        for ep_name, ep_url in endpoints:
            if hit_429 or _has_hd_ig_pic(best_user):
                break
            for variant_name, m_headers in header_variants:
                try:
                    res = await m_client.get(ep_url, headers=m_headers)
                    last_status = res.status_code
                    if res.status_code == 429:
                        hit_429 = True
                        if trace is not None:
                            trace.append(f"{ep_name}[{variant_name}]=429")
                        break
                    if res.status_code == 404:
                        if trace is not None:
                            trace.append(f"{ep_name}[{variant_name}]=404:{_summarize_ig_api_reason(res)}")
                        break
                    if res.status_code in (401, 403):
                        saw_login = True
                        reason = _summarize_ig_api_reason(res)
                        if trace is not None:
                            trace.append(f"{ep_name}[{variant_name}]={res.status_code}:{reason}")
                        # Instagram WAF block applies to the entire httpx client/IP; don't hammer 3 times
                        if "something_went_wrong" in reason.lower() or "sorry" in reason.lower():
                            break
                        continue
                    if 300 <= res.status_code < 400:
                        loc = res.headers.get("location") or ""
                        loc_path = (urlparse(loc).path or "")[:32]
                        if _is_login_wall_url(loc):
                            saw_login = True
                        if trace is not None:
                            trace.append(f"{ep_name}[{variant_name}]={res.status_code}:redir:{loc_path}")
                        continue
                    if res.status_code != 200:
                        if trace is not None:
                            trace.append(f"{ep_name}[{variant_name}]={res.status_code}:{_summarize_ig_api_reason(res)}")
                        continue
                    ctype = (res.headers.get("content-type") or "").lower()
                    if "json" not in ctype:
                        if trace is not None:
                            trace.append(f"{ep_name}[{variant_name}]=200:{_summarize_ig_api_reason(res)}")
                        continue
                    body = res.json()
                    if not isinstance(body, dict):
                        if trace is not None:
                            trace.append(f"{ep_name}[{variant_name}]=200:json_non_dict")
                        continue
                    if _response_body_looks_like_login(body):
                        saw_login = True
                        if trace is not None:
                            trace.append(f"{ep_name}[{variant_name}]=200:{_summarize_ig_api_reason(res)}")
                        continue
                    info_user = body.get("user")
                    if not isinstance(info_user, dict):
                        if trace is not None:
                            trace.append(f"{ep_name}[{variant_name}]=200:{_summarize_ig_api_reason(res)}")
                        continue
                    i_uname = info_user.get("username")
                    if isinstance(i_uname, str) and i_uname.strip() and i_uname.strip().lower() != target_lower:
                        if trace is not None:
                            trace.append(f"{ep_name}[{variant_name}]=200:uname_mismatch")
                        continue
                    if _pick_best_ig_dp(info_user):
                        score = _ig_dp_quality_score(info_user)
                        if trace is not None:
                            trace.append(f"{ep_name}[{variant_name}]=200:dim={_fmt_ig_dim(info_user)}")
                        if score > best_score:
                            best_score = score
                            best_user = info_user
                            best_ep = ep_name
                        if _has_hd_ig_pic(info_user):
                            return best_user, best_ep, last_status, hit_429, saw_login, saw_default
                    else:
                        saw_default = True
                        if trace is not None:
                            trace.append(f"{ep_name}[{variant_name}]=200:default_avatar")
                except Exception as exc:
                    if trace is not None:
                        trace.append(f"{ep_name}[{variant_name}]=err:{type(exc).__name__}")
                    continue

    return best_user, best_ep, last_status, hit_429, saw_login, saw_default


async def _fetch_ig_graphql_user(
    *,
    client: Any,
    user_id: str,
    username: str,
    target_lower: str,
    cookie_header: str,
    csrf: Optional[str],
    custom_ua: str,
    gql_tokens: dict[str, str],
    trace: Optional[list[str]] = None,
) -> tuple[Optional[dict[str, Any]], str, int, bool, bool, bool]:
    """
    Query Instagram's modern PolarisProfilePageContentQuery GraphQL endpoint using the
    same curl_cffi Chrome session + tokens extracted from html_profile.
    """
    app_id = gql_tokens.get("app_id") or "936619743392459"
    lsd = gql_tokens.get("lsd") or ""
    fb_dtsg = gql_tokens.get("fb_dtsg") or ""
    doc_ids: list[str] = []
    if gql_tokens.get("doc_id"):
        doc_ids.append(gql_tokens["doc_id"])
    for d_id in _IG_GQL_PROFILE_DOC_IDS:
        if d_id not in doc_ids:
            doc_ids.append(d_id)

    gql_headers: dict[str, str] = {
        "Content-Type": "application/x-www-form-urlencoded",
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "Origin": "https://www.instagram.com",
        "Referer": f"https://www.instagram.com/{quote(username)}/",
        "X-IG-App-ID": app_id,
        "X-ASBD-ID": "129477",
        "X-FB-Friendly-Name": "PolarisProfilePageContentQuery",
        "X-Requested-With": "XMLHttpRequest",
        "Sec-Fetch-Dest": "empty",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Site": "same-origin",
    }
    if custom_ua:
        gql_headers["User-Agent"] = custom_ua
    if cookie_header:
        gql_headers["Cookie"] = cookie_header
    if csrf:
        gql_headers["X-CSRFToken"] = csrf
    if lsd:
        gql_headers["X-FB-LSD"] = lsd

    variables = json.dumps(
        {
            "id": str(user_id),
            "render_surface": "PROFILE",
            "enable_integrity_filters": True,
        },
        separators=(",", ":"),
    )

    best_user: Optional[dict[str, Any]] = None
    best_ep = "none"
    best_score = 0
    last_status = 0
    hit_429 = False
    saw_login = False
    saw_default = False

    if trace is not None:
        trace.append(f"gql_tok[lsd={bool(lsd)},dtsg={bool(fb_dtsg)},dyn={bool(gql_tokens.get('doc_id'))}]")

    gql_urls = (
        ("gql_query", "https://www.instagram.com/graphql/query"),
        ("api_graphql", "https://www.instagram.com/api/graphql"),
    )
    for ep_name, gql_url in gql_urls:
        if hit_429 or _has_hd_ig_pic(best_user):
            break
        for doc_id in doc_ids:
            form_data: dict[str, str] = {
                "av": "0",
                "__d": "www",
                "__user": "0",
                "__a": "1",
                "fb_api_caller_class": "RelayModern",
                "fb_api_req_friendly_name": "PolarisProfilePageContentQuery",
                "variables": variables,
                "server_timestamps": "true",
                "doc_id": doc_id,
            }
            if lsd:
                form_data["lsd"] = lsd
            if fb_dtsg:
                form_data["fb_dtsg"] = fb_dtsg
                form_data["jazoest"] = "2" + str(sum(ord(c) for c in fb_dtsg))
            try:
                res = await client.post(gql_url, headers=gql_headers, data=form_data, allow_redirects=False)
                last_status = res.status_code
                if res.status_code == 429:
                    hit_429 = True
                    if trace is not None:
                        trace.append(f"{ep_name}[{doc_id[-5:]}]=429")
                    break
                if res.status_code in (401, 403):
                    saw_login = True
                    if trace is not None:
                        trace.append(f"{ep_name}[{doc_id[-5:]}]={res.status_code}:{_summarize_ig_api_reason(res)}")
                    break
                if res.status_code != 200:
                    if trace is not None:
                        trace.append(f"{ep_name}[{doc_id[-5:]}]={res.status_code}:{_summarize_ig_api_reason(res)}")
                    continue
                ctype = (res.headers.get("content-type") or "").lower()
                raw_text = (res.text or "").lstrip()
                if raw_text.startswith("for (;;);"):
                    raw_text = raw_text[len("for (;;);"):].lstrip()
                if not raw_text or raw_text.startswith("<"):
                    if trace is not None:
                        trace.append(f"{ep_name}[{doc_id[-5:]}]=200:html_or_empty")
                    break
                if "json" not in ctype and "javascript" not in ctype and not raw_text.startswith("{"):
                    if trace is not None:
                        trace.append(f"{ep_name}[{doc_id[-5:]}]=200:{_summarize_ig_api_reason(res)}")
                    break

                parsed_bodies: list[dict[str, Any]] = []
                try:
                    single = json.loads(raw_text)
                    if isinstance(single, dict):
                        parsed_bodies.append(single)
                except ValueError:
                    for line in raw_text.splitlines():
                        line_s = line.strip()
                        if line_s.startswith("for (;;);"):
                            line_s = line_s[len("for (;;);"):].strip()
                        if not line_s.startswith("{"):
                            continue
                        try:
                            chunk = json.loads(line_s)
                            if isinstance(chunk, dict):
                                parsed_bodies.append(chunk)
                        except ValueError:
                            continue

                if not parsed_bodies:
                    if trace is not None:
                        preview = re.sub(r"[^A-Za-z0-9_.\-:]+", "_", raw_text[:36]).strip("_")
                        trace.append(f"{ep_name}[{doc_id[-5:]}]=200:unparsed:{preview}")
                    continue

                if any(_response_body_looks_like_login(b) for b in parsed_bodies):
                    saw_login = True
                    msg_hint = ""
                    for b in parsed_bodies:
                        if b.get("message") or b.get("error_title"):
                            msg_hint = re.sub(r"[^A-Za-z0-9_.\- /]+", "", str(b.get("message") or b.get("error_title"))).strip().replace(" ", "_")[:36]
                            break
                    if trace is not None:
                        trace.append(f"{ep_name}[{doc_id[-5:]}]=200:{msg_hint or 'login_required'}")
                    break

                gql_user: Optional[dict[str, Any]] = None
                gql_user_score = -1
                for body in parsed_bodies:
                    cand_user: Optional[dict[str, Any]] = None
                    data_part = body.get("data")
                    if isinstance(data_part, dict):
                        cand = data_part.get("user") or data_part.get("xig_user_by_igid_v2")
                        if isinstance(cand, dict):
                            cand_user = cand
                    if cand_user is None:
                        cand_user = _find_ig_user_node_in_json(body, target_lower)
                    if isinstance(cand_user, dict):
                        c_uname = cand_user.get("username")
                        if isinstance(c_uname, str) and c_uname.strip() and c_uname.strip().lower() != target_lower:
                            continue
                        c_score = _ig_dp_quality_score(cand_user)
                        if gql_user is None or c_score > gql_user_score:
                            gql_user = cand_user
                            gql_user_score = c_score

                if not isinstance(gql_user, dict):
                    err_hint = ""
                    for b in parsed_bodies:
                        if b.get("errorSummary") or b.get("errorDescription") or b.get("message"):
                            raw_err = str(b.get("errorSummary") or b.get("message") or b.get("errorDescription"))
                            err_hint = "gql:" + re.sub(r"[^A-Za-z0-9_.\- /]+", "", raw_err).strip().replace(" ", "_")[:36]
                            break
                        errs = b.get("errors")
                        if isinstance(errs, list) and errs and isinstance(errs[0], dict) and errs[0].get("message"):
                            err_hint = "gql:" + re.sub(r"[^A-Za-z0-9_.\- /]+", "", str(errs[0]["message"])).strip().replace(" ", "_")[:36]
                            break
                    if not err_hint:
                        keys_str = ",".join(list(parsed_bodies[0].keys())[:4])
                        err_hint = f"no_user[{keys_str[:32]}]"
                    if trace is not None:
                        trace.append(f"{ep_name}[{doc_id[-5:]}]=200:{err_hint}")
                    continue

                if _pick_best_ig_dp(gql_user):
                    score = _ig_dp_quality_score(gql_user)
                    if trace is not None:
                        trace.append(f"{ep_name}[{doc_id[-5:]}]=200:dim={_fmt_ig_dim(gql_user)}")
                    if score > best_score:
                        best_score = score
                        best_user = gql_user
                        best_ep = ep_name
                    if _has_hd_ig_pic(gql_user):
                        return best_user, best_ep, last_status, hit_429, saw_login, saw_default
                else:
                    saw_default = True
                    if trace is not None:
                        trace.append(f"{ep_name}[{doc_id[-5:]}]=200:default_avatar")
            except (CurlRequestsError, ValueError) as exc:
                if trace is not None:
                    trace.append(f"{ep_name}[{doc_id[-5:]}]=err:{type(exc).__name__}")
                continue
        if best_user:
            break

    return best_user, best_ep, last_status, hit_429, saw_login, saw_default


@app.post("/api/instagram-dp", dependencies=[Depends(verify_api_key)])
async def fetch_instagram_dp(request: Request, payload: InstagramDpRequest):
    """Fetch Instagram profile picture (HD), full name, and bio using direct HTTP + sticky residential proxy (no yt-dlp)."""
    check_backend_rate_limit(request, "instagram_dp", max_requests=45, window_sec=60)

    username = (payload.username or "").strip().lstrip("@").rstrip("/").strip()
    if (
        not username
        or len(username) > 30
        or not re.fullmatch(r"[A-Za-z0-9._]+", username)
        or ".." in username
        or username == "."
        or username.lower() in _IG_RESERVED_PATHS
    ):
        return {
            "success": False,
            "errorCode": "IG_DP_INVALID_INPUT",
            "error": "Please enter a valid Instagram username or profile URL.",
            "status": 400,
        }

    explicit_proxy = (
        validate_safe_proxy_url(payload.proxyUrl)
        if payload.proxyUrl and payload.proxyUrl.strip()
        else None
    )

    cookie_map, cookie_source = _load_instagram_cookies(payload.cookies)
    has_session = bool(cookie_map.get("sessionid"))
    cookie_header = "; ".join(f"{k}={v}" for k, v in cookie_map.items())
    csrf = cookie_map.get("csrftoken")
    custom_ua = _sanitize_header_value(payload.userAgent)

    # Scope cache key by cookies + proxy + UA so Admin settings updates take effect immediately
    config_fp = hashlib.sha256(
        f"{cookie_header}\0{explicit_proxy or INSTAGRAM_STICKY_PROXY or ''}\0{custom_ua}".encode("utf-8")
    ).hexdigest()[:12]
    cache_key = f"{username.lower()}:{config_fp}"
    cached = ig_dp_cache.get(cache_key)
    if cached and _is_valid_real_ig_dp_url(str(cached.get("imageUrl") or "")):
        cached_proxy = cached.get("_proxyUrl")
        cached_ext = str(cached.get("format") or "JPG").lower()
        proxy_token = register_proxy_job(
            media_url=cached["imageUrl"],
            title=f"{cached.get('username') or username}_instagram_dp",
            ext=cached_ext,
            suffix="hd",
            proxy_url=cached_proxy,
            referer="https://www.instagram.com/",
            platform="instagram",
        )
        public_cached = {k: v for k, v in cached.items() if not k.startswith("_")}
        public_cached["proxyPath"] = f"/api/proxy?token={proxy_token}&dl=0"
        return {"success": True, "cached": True, "data": public_cached}

    # Let curl_cffi(impersonate="chrome") supply its own matched Chrome User-Agent & sec-ch-ua
    # unless an explicit custom UA was configured in Admin settings.
    # Keep consistent Web/Chrome headers across both www.instagram.com and i.instagram.com when sending
    # web session cookies so Chrome TLS + headers + cookies never trigger a useragent mismatch.
    web_headers: dict[str, str] = {
        "x-ig-app-id": "936619743392459",
        "X-IG-WWW-Claim": "0",
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "X-ASBD-ID": "129477",
        "X-Requested-With": "XMLHttpRequest",
        "Origin": "https://www.instagram.com",
        "Referer": f"https://www.instagram.com/{quote(username)}/",
        "Sec-Fetch-Dest": "empty",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Site": "same-origin",
    }
    mobile_web_headers: dict[str, str] = {
        "x-ig-app-id": "936619743392459",
        "X-IG-WWW-Claim": "0",
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "X-ASBD-ID": "129477",
        "Origin": "https://www.instagram.com",
        "Referer": "https://www.instagram.com/",
        "Sec-Fetch-Dest": "empty",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Site": "same-site",
    }
    html_headers: dict[str, str] = {
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "none",
        "Upgrade-Insecure-Requests": "1",
    }
    public_html_headers: dict[str, str] = dict(html_headers)
    crawler_html_headers: dict[str, str] = {
        "User-Agent": _IG_CRAWLER_UA,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }
    if custom_ua:
        web_headers["User-Agent"] = custom_ua
        mobile_web_headers["User-Agent"] = custom_ua
        html_headers["User-Agent"] = custom_ua
        public_html_headers["User-Agent"] = custom_ua
    if cookie_header:
        web_headers["Cookie"] = cookie_header
        mobile_web_headers["Cookie"] = cookie_header
        html_headers["Cookie"] = cookie_header
    if csrf:
        web_headers["X-CSRFToken"] = csrf
        mobile_web_headers["X-CSRFToken"] = csrf

    profile_page_url = f"https://www.instagram.com/{quote(username)}/"
    profile_endpoints = (
        (
            "web_profile_info",
            f"https://www.instagram.com/api/v1/users/web_profile_info/?username={quote(username)}",
            web_headers,
        ),
        (
            "i_web_profile_info",
            f"https://i.instagram.com/api/v1/users/web_profile_info/?username={quote(username)}",
            mobile_web_headers,
        ),
    )
    topsearch_url = f"https://www.instagram.com/web/search/topsearch/?context=blended&query={quote(username)}"
    proxy_candidates = get_instagram_sticky_proxy_candidates(explicit_proxy, max_tries=3)

    user_obj: Optional[dict[str, Any]] = None
    search_user_fallback: Optional[dict[str, Any]] = None
    html_user_fallback: Optional[dict[str, Any]] = None
    meta_user_holder: Optional[dict[str, Any]] = None
    discovered_user_id: Optional[str] = None
    used_proxy: Optional[str] = None
    winning_endpoint = "none"
    default_avatar_seen = False
    http_404 = False
    page_missing = False
    soft_user_null = False
    login_required = False
    rate_limited = False
    last_status = 0
    last_endpoint = "none"
    last_proxy_error = ""
    target_lower = username.lower()
    cookie_flags = _summarize_ig_cookie_flags(cookie_map)
    trace_steps: list[str] = []

    for candidate_proxy in proxy_candidates:
        proxy_label = _mask_proxy_for_log(candidate_proxy)
        try:
            session_kwargs: dict[str, Any] = {
                "impersonate": "chrome",
                "timeout": 15.0,
                "verify": True,
            }
            if candidate_proxy:
                session_kwargs["proxy"] = candidate_proxy

            async with curl_requests.AsyncSession(**session_kwargs) as client:
                proxy_hit_429 = False

                # Step 1: web_profile_info (www + i.instagram.com)
                for ep_name, endpoint, ep_headers in profile_endpoints:
                    try:
                        res, final_url = await _fetch_ig_profile_with_safe_redirects(
                            client, endpoint, ep_headers
                        )
                        last_status = res.status_code
                        last_endpoint = ep_name

                        if res.status_code == 404:
                            http_404 = True
                            trace_steps.append(f"{ep_name}=404:{_summarize_ig_api_reason(res)}")
                            continue
                        if res.status_code == 429:
                            rate_limited = True
                            proxy_hit_429 = True
                            trace_steps.append(f"{ep_name}=429")
                            continue
                        if _is_login_wall_url(final_url) or res.status_code in (401, 403):
                            login_required = True
                            r_path = (urlparse(final_url).path or "")[:32] if _is_login_wall_url(final_url) else _summarize_ig_api_reason(res)
                            trace_steps.append(f"{ep_name}={res.status_code}:{r_path}")
                            continue

                        content_type = (res.headers.get("content-type") or "").lower()
                        if res.status_code != 200:
                            trace_steps.append(f"{ep_name}={res.status_code}:{_summarize_ig_api_reason(res)}")
                            continue
                        if "json" not in content_type:
                            login_required = True
                            trace_steps.append(f"{ep_name}=200:{_summarize_ig_api_reason(res)}")
                            continue

                        body = res.json()
                        if not isinstance(body, dict):
                            trace_steps.append(f"{ep_name}=200:json_non_dict")
                            continue
                        if _response_body_looks_like_login(body):
                            login_required = True
                            trace_steps.append(f"{ep_name}=200:{_summarize_ig_api_reason(res)}")
                            continue

                        data_part = body.get("data")
                        if isinstance(data_part, dict) and "user" in data_part:
                            if not data_part.get("user"):
                                soft_user_null = True
                                trace_steps.append(f"{ep_name}=200:user_null")
                                continue
                            if isinstance(data_part["user"], dict):
                                candidate_user = data_part["user"]
                                c_uname = candidate_user.get("username")
                                if isinstance(c_uname, str) and c_uname.strip() and c_uname.strip().lower() != target_lower:
                                    trace_steps.append(f"{ep_name}=200:uname_mismatch")
                                    continue
                                uid_val = candidate_user.get("id") or candidate_user.get("pk")
                                if uid_val is not None and str(uid_val).isdigit():
                                    discovered_user_id = str(uid_val)
                                if meta_user_holder is None:
                                    meta_user_holder = candidate_user
                                if _pick_best_ig_dp(candidate_user):
                                    user_obj = candidate_user
                                    winning_endpoint = ep_name
                                    trace_steps.append(f"{ep_name}=200:dim={_fmt_ig_dim(candidate_user)},uid={bool(discovered_user_id)}")
                                    break
                                else:
                                    default_avatar_seen = True
                                    trace_steps.append(f"{ep_name}=200:default_avatar")
                        else:
                            trace_steps.append(f"{ep_name}=200:{_summarize_ig_api_reason(res)}")
                    except (CurlRequestsError, ValueError) as exc:
                        last_proxy_error = f"{ep_name}:{type(exc).__name__}"
                        trace_steps.append(f"{ep_name}=err:{type(exc).__name__}")
                        print(f"[ig-dp] req_err user={username} proxy={proxy_label} ep={ep_name} err={exc}")
                        continue

                # Step 2: topsearch fallback (resolves user_id & basic DP even if web_profile_info returns null/404)
                if not user_obj and not proxy_hit_429:
                    try:
                        ts_res, ts_final_url = await _fetch_ig_profile_with_safe_redirects(
                            client, topsearch_url, web_headers
                        )
                        last_status = ts_res.status_code
                        last_endpoint = "topsearch"
                        if ts_res.status_code == 429:
                            rate_limited = True
                            proxy_hit_429 = True
                            trace_steps.append("topsearch=429")
                        elif _is_login_wall_url(ts_final_url) or ts_res.status_code in (401, 403):
                            login_required = True
                            r_path = (urlparse(ts_final_url).path or "")[:32] if _is_login_wall_url(ts_final_url) else _summarize_ig_api_reason(ts_res)
                            trace_steps.append(f"topsearch={ts_res.status_code}:{r_path}")
                        elif ts_res.status_code == 200 and "json" in (ts_res.headers.get("content-type") or "").lower():
                            ts_body = ts_res.json()
                            if isinstance(ts_body, dict):
                                if _response_body_looks_like_login(ts_body):
                                    login_required = True
                                    trace_steps.append(f"topsearch=200:{_summarize_ig_api_reason(ts_res)}")
                                else:
                                    users_list = ts_body.get("users")
                                    matched_ts = False
                                    if isinstance(users_list, list):
                                        for entry in users_list:
                                            u = entry.get("user") if isinstance(entry, dict) else None
                                            if (
                                                isinstance(u, dict)
                                                and isinstance(u.get("username"), str)
                                                and u["username"].strip().lower() == target_lower
                                            ):
                                                matched_ts = True
                                                if meta_user_holder is None:
                                                    meta_user_holder = u
                                                if _pick_best_ig_dp(u):
                                                    search_user_fallback = u
                                                else:
                                                    default_avatar_seen = True
                                                pk_val = u.get("pk") or u.get("id")
                                                if pk_val is not None and str(pk_val).isdigit():
                                                    discovered_user_id = str(pk_val)
                                                trace_steps.append(f"topsearch=200:match,dim={_fmt_ig_dim(u)},uid={bool(discovered_user_id)}")
                                                break
                                    if not matched_ts:
                                        trace_steps.append("topsearch=200:no_match")
                        else:
                            trace_steps.append(f"topsearch={ts_res.status_code}:{_summarize_ig_api_reason(ts_res)}")
                    except (CurlRequestsError, ValueError) as exc:
                        last_proxy_error = f"topsearch:{type(exc).__name__}"
                        trace_steps.append(f"topsearch=err:{type(exc).__name__}")
                        print(f"[ig-dp] req_err user={username} proxy={proxy_label} ep=topsearch err={exc}")

                # Step 3: Profile HTML fallback (authenticated first, then unauthenticated public/crawler HTML
                # since logged-in HTML often omits SSR profile metadata while providing user_id + GraphQL tokens)
                html_winning_ep = "html_profile"
                gql_tokens: dict[str, str] = {}
                if not user_obj and not discovered_user_id and not proxy_hit_429:
                    html_attempts: list[tuple[str, dict[str, str]]] = []
                    if cookie_header:
                        html_attempts.append(("html_profile", html_headers))
                    html_attempts.append(("html_public", public_html_headers))
                    html_attempts.append(("html_crawler", crawler_html_headers))

                    for ep_name, ep_html_headers in html_attempts:
                        if _has_hd_ig_pic(html_user_fallback) and discovered_user_id:
                            break
                        if proxy_hit_429 or page_missing:
                            break
                        try:
                            html_res, html_final_url = await _fetch_ig_profile_with_safe_redirects(
                                client, profile_page_url, ep_html_headers
                            )
                            last_status = html_res.status_code
                            last_endpoint = ep_name
                            if html_res.status_code == 429:
                                rate_limited = True
                                proxy_hit_429 = True
                                trace_steps.append(f"{ep_name}=429")
                                break
                            if _is_login_wall_url(html_final_url):
                                if ep_name == "html_profile":
                                    login_required = True
                                trace_steps.append(f"{ep_name}={html_res.status_code}:login_wall")
                                continue
                            if html_res.status_code == 404:
                                page_missing = True
                                trace_steps.append(f"{ep_name}=404")
                                break
                            if html_res.status_code == 200:
                                page_text = html_res.text or ""
                                page_tokens = _extract_ig_gql_tokens_from_html(page_text)
                                for tk, tv in page_tokens.items():
                                    if tv and (ep_name == "html_profile" or tk not in gql_tokens):
                                        gql_tokens[tk] = tv
                                fallback_user = _extract_ig_dp_from_html(page_text, username)
                                if fallback_user:
                                    if meta_user_holder is None:
                                        meta_user_holder = fallback_user
                                    else:
                                        meta_user_holder = _merge_ig_user_metadata(meta_user_holder, fallback_user)
                                    if _pick_best_ig_dp(fallback_user):
                                        if html_user_fallback is None or _ig_dp_quality_score(fallback_user) > _ig_dp_quality_score(html_user_fallback):
                                            html_user_fallback = _merge_ig_user_metadata(fallback_user, html_user_fallback or meta_user_holder)
                                            html_winning_ep = ep_name
                                    else:
                                        default_avatar_seen = True
                                    fb_uid = fallback_user.get("id") or fallback_user.get("pk")
                                    if fb_uid is not None and str(fb_uid).isdigit() and not discovered_user_id:
                                        discovered_user_id = str(fb_uid)
                                uid_from_html = _extract_ig_user_id_from_html(page_text)
                                if uid_from_html and not discovered_user_id:
                                    discovered_user_id = uid_from_html
                                if not fallback_user and not uid_from_html:
                                    if _html_looks_like_page_missing(page_text):
                                        page_missing = True
                                        trace_steps.append(f"{ep_name}=200:page_missing")
                                        break
                                    elif _html_looks_like_login_wall(page_text, username):
                                        if ep_name == "html_profile":
                                            login_required = True
                                        trace_steps.append(f"{ep_name}=200:login_html")
                                    else:
                                        trace_steps.append(f"{ep_name}=200:no_user_no_uid")
                                else:
                                    trace_steps.append(f"{ep_name}=200:dim={_fmt_ig_dim(fallback_user)},uid={bool(discovered_user_id)}")
                                if _has_hd_ig_pic(html_user_fallback) and discovered_user_id:
                                    break
                            else:
                                trace_steps.append(f"{ep_name}={html_res.status_code}")
                        except (CurlRequestsError, ValueError) as exc:
                            last_proxy_error = f"{ep_name}:{type(exc).__name__}"
                            trace_steps.append(f"{ep_name}=err:{type(exc).__name__}")
                            print(f"[ig-dp] req_err user={username} proxy={proxy_label} ep={ep_name} err={exc}")

                # Step 4a: Authenticated GraphQL PolarisProfilePageContentQuery via curl_cffi Chrome session
                if discovered_user_id and not _has_hd_ig_pic(user_obj) and not proxy_hit_429:
                    try:
                        g_user, g_ep, g_status, g_429, g_login, g_default = await _fetch_ig_graphql_user(
                            client=client,
                            user_id=discovered_user_id,
                            username=username,
                            target_lower=target_lower,
                            cookie_header=cookie_header,
                            csrf=csrf,
                            custom_ua=custom_ua,
                            gql_tokens=gql_tokens,
                            trace=trace_steps,
                        )
                        if g_status:
                            last_status = g_status
                            last_endpoint = g_ep if g_ep != "none" else "gql_query"
                        if g_429:
                            rate_limited = True
                        if g_login and not g_user:
                            login_required = True
                        if g_default:
                            default_avatar_seen = True
                        if g_user:
                            if meta_user_holder is None:
                                meta_user_holder = g_user
                            if _ig_dp_quality_score(g_user) > _ig_dp_quality_score(user_obj):
                                user_obj = _merge_ig_user_metadata(g_user, user_obj or meta_user_holder)
                                winning_endpoint = g_ep
                    except Exception as exc:
                        last_proxy_error = f"gql:{type(exc).__name__}"
                        trace_steps.append(f"gql=err:{type(exc).__name__}")
                        print(f"[ig-dp] req_err user={username} proxy={proxy_label} ep=gql err={exc}")

                # Step 4b: curl_cffi Chrome-TLS /users/{user_id}/info/ (try BOTH i.instagram.com and www.instagram.com;
                # do NOT skip i_user_info_web when www_user_info hits 429 since they are separate rate-limit buckets)
                if discovered_user_id and not _has_hd_ig_pic(user_obj):
                    info_endpoints = (
                        (
                            "i_user_info_web",
                            f"https://i.instagram.com/api/v1/users/{discovered_user_id}/info/",
                            mobile_web_headers,
                        ),
                        (
                            "www_user_info",
                            f"https://www.instagram.com/api/v1/users/{discovered_user_id}/info/",
                            web_headers,
                        ),
                    )
                    for ep_name, info_url, info_headers in info_endpoints:
                        try:
                            info_res, info_final_url = await _fetch_ig_profile_with_safe_redirects(
                                client, info_url, info_headers
                            )
                            last_status = info_res.status_code
                            last_endpoint = ep_name
                            if info_res.status_code == 429:
                                rate_limited = True
                                trace_steps.append(f"{ep_name}=429")
                                continue
                            if _is_login_wall_url(info_final_url) or info_res.status_code in (401, 403):
                                login_required = True
                                r_path = (urlparse(info_final_url).path or "")[:32] if _is_login_wall_url(info_final_url) else _summarize_ig_api_reason(info_res)
                                trace_steps.append(f"{ep_name}={info_res.status_code}:{r_path}")
                                continue
                            if info_res.status_code == 200 and "json" in (info_res.headers.get("content-type") or "").lower():
                                info_body = info_res.json()
                                if isinstance(info_body, dict):
                                    if _response_body_looks_like_login(info_body):
                                        login_required = True
                                        trace_steps.append(f"{ep_name}=200:{_summarize_ig_api_reason(info_res)}")
                                        continue
                                    info_user = info_body.get("user")
                                    if isinstance(info_user, dict):
                                        i_uname = info_user.get("username")
                                        if isinstance(i_uname, str) and i_uname.strip() and i_uname.strip().lower() != target_lower:
                                            trace_steps.append(f"{ep_name}=200:uname_mismatch")
                                            continue
                                        if meta_user_holder is None:
                                            meta_user_holder = info_user
                                        if _pick_best_ig_dp(info_user):
                                            trace_steps.append(f"{ep_name}=200:dim={_fmt_ig_dim(info_user)}")
                                            if _ig_dp_quality_score(info_user) > _ig_dp_quality_score(user_obj):
                                                user_obj = _merge_ig_user_metadata(info_user, user_obj or meta_user_holder)
                                                winning_endpoint = ep_name
                                            if _has_hd_ig_pic(user_obj):
                                                break
                                        else:
                                            default_avatar_seen = True
                                            trace_steps.append(f"{ep_name}=200:default_avatar")
                                    else:
                                        trace_steps.append(f"{ep_name}=200:{_summarize_ig_api_reason(info_res)}")
                            else:
                                trace_steps.append(f"{ep_name}={info_res.status_code}:{_summarize_ig_api_reason(info_res)}")
                        except (CurlRequestsError, ValueError) as exc:
                            last_proxy_error = f"{ep_name}:{type(exc).__name__}"
                            trace_steps.append(f"{ep_name}=err:{type(exc).__name__}")
                            print(f"[ig-dp] req_err user={username} proxy={proxy_label} ep={ep_name} err={exc}")
                            continue

                # Step 4c: Last-resort clean httpx Android mobile client (breaks early if WAF returns 403)
                if not _has_hd_ig_pic(user_obj) and not proxy_hit_429:
                    mobile_endpoints: list[tuple[str, str]] = []
                    if discovered_user_id:
                        mobile_endpoints.append(
                            ("i_user_info", f"https://i.instagram.com/api/v1/users/{discovered_user_id}/info/")
                        )
                    else:
                        mobile_endpoints.append(
                            ("i_username_info", f"https://i.instagram.com/api/v1/users/{quote(username)}/usernameinfo/")
                        )

                    try:
                        m_user, m_ep, m_status, m_429, m_login, m_default = await _fetch_ig_mobile_api_user(
                            proxy_url=candidate_proxy,
                            endpoints=mobile_endpoints,
                            cookie_header=cookie_header,
                            csrf=csrf,
                            target_lower=target_lower,
                            trace=trace_steps,
                        )
                        if m_status:
                            last_status = m_status
                            last_endpoint = m_ep if m_ep != "none" else mobile_endpoints[0][0]
                        if m_429:
                            rate_limited = True
                            proxy_hit_429 = True
                        if m_login and not m_user:
                            login_required = True
                        if m_default:
                            default_avatar_seen = True
                        if m_user:
                            if meta_user_holder is None:
                                meta_user_holder = m_user
                            m_uid = m_user.get("pk") or m_user.get("id")
                            if m_uid is not None and str(m_uid).isdigit() and not discovered_user_id:
                                discovered_user_id = str(m_uid)
                            if _ig_dp_quality_score(m_user) > _ig_dp_quality_score(user_obj):
                                user_obj = _merge_ig_user_metadata(m_user, user_obj or meta_user_holder)
                                winning_endpoint = m_ep
                    except Exception as exc:
                        last_proxy_error = f"i_mobile:{type(exc).__name__}"
                        trace_steps.append(f"i_mobile=err:{type(exc).__name__}")
                        print(f"[ig-dp] req_err user={username} proxy={proxy_label} ep=i_mobile err={exc}")

                if not user_obj:
                    if search_user_fallback and _pick_best_ig_dp(search_user_fallback):
                        user_obj = search_user_fallback
                        winning_endpoint = "topsearch"
                    elif html_user_fallback and _pick_best_ig_dp(html_user_fallback):
                        user_obj = html_user_fallback
                        winning_endpoint = html_winning_ep

                if user_obj:
                    user_obj = _merge_ig_user_metadata(user_obj, meta_user_holder)
                    http_404 = False
                    page_missing = False
                    soft_user_null = False
                    used_proxy = candidate_proxy
                    if candidate_proxy:
                        set_instagram_sticky_proxy(candidate_proxy)
                    break

                if proxy_hit_429 and candidate_proxy:
                    clear_instagram_sticky_proxy(candidate_proxy)
                    continue

                if page_missing:
                    if candidate_proxy:
                        set_instagram_sticky_proxy(candidate_proxy)
                    break

                if login_required and not http_404 and not soft_user_null:
                    break
        except Exception as exc:
            last_proxy_error = f"session:{type(exc).__name__}"
            print(f"[ig-dp] proxy_session_err user={username} proxy={proxy_label} err={exc}")
            if candidate_proxy:
                clear_instagram_sticky_proxy(candidate_proxy)
            continue

    if not user_obj:
        # Non-secret diagnostic log on VPS to pinpoint cookie/proxy/endpoint issues
        print(
            f"[ig-dp] trace user={username} cookies={cookie_flags} ua_custom={bool(custom_ua)} "
            f"steps={'; '.join(trace_steps) or 'none'}"
        )
        print(
            f"[ig-dp] fail user={username} has_session={has_session} cookie_src={cookie_source} "
            f"proxy_tries={len(proxy_candidates)} last_ep={last_endpoint} last_status={last_status} "
            f"default_avatar={default_avatar_seen} http_404={http_404} page_missing={page_missing} "
            f"soft_null={soft_user_null} login_req={login_required} rate_lim={rate_limited} "
            f"uid={bool(discovered_user_id)} err={last_proxy_error or 'none'}"
        )
        if page_missing:
            return {
                "success": False,
                "status": 404,
                "errorCode": "IG_DP_USER_NOT_FOUND",
                "error": f'Instagram account "@{username}" was not found. Please check the username spelling and try again.',
            }
        if rate_limited:
            return {
                "success": False,
                "status": 429,
                "errorCode": "IG_RATE_LIMITED",
                "error": "Instagram temporarily rate-limited requests from this server. Please wait a minute and try again.",
            }
        if login_required and has_session:
            return {
                "success": False,
                "status": 401,
                "errorCode": "IG_DP_COOKIES_EXPIRED",
                "error": "Instagram rejected the configured session cookies (expired or verification required). Please refresh the Instagram cookies in Admin → Downloader settings.",
            }
        if default_avatar_seen and meta_user_holder is not None:
            resolved_name = (
                meta_user_holder.get("username").strip()
                if isinstance(meta_user_holder.get("username"), str) and meta_user_holder.get("username").strip()
                else username
            )
            return {
                "success": False,
                "status": 404,
                "errorCode": "IG_DP_NO_IMAGE",
                "error": f'Instagram only returned a default placeholder avatar for "@{resolved_name}". Either this account has no profile picture set, or the session cookies/proxy are being restricted.',
            }
        if login_required or (not has_session and (http_404 or soft_user_null)):
            return {
                "success": False,
                "status": 401,
                "errorCode": "IG_DP_LOGIN_REQUIRED",
                "error": "Instagram requires valid session cookies to fetch profile details. Please add Instagram cookies in Admin → Downloader settings.",
            }
        if http_404 and not soft_user_null:
            return {
                "success": False,
                "status": 404,
                "errorCode": "IG_DP_USER_NOT_FOUND",
                "error": f'Instagram account "@{username}" was not found. Please check the username spelling and try again.',
            }
        return {
            "success": False,
            "status": 502,
            "errorCode": "IG_DP_FETCH_FAILED",
            "error": (
                "Could not fetch this Instagram profile right now. Please verify the username and try again."
                if last_status
                else "Could not connect to Instagram profile endpoint. Please check the configured proxy and try again."
            ),
        }

    best_pic = _pick_best_ig_dp(user_obj)
    resolved_username = (
        user_obj.get("username").strip()
        if isinstance(user_obj.get("username"), str) and user_obj.get("username").strip()
        else username
    )
    is_private = bool(user_obj.get("is_private"))
    is_verified = bool(user_obj.get("is_verified"))

    if not best_pic:
        return {
            "success": False,
            "status": 403 if is_private else 404,
            "errorCode": "IG_DP_PRIVATE_ACCOUNT" if is_private else "IG_DP_NO_IMAGE",
            "error": (
                f'The account "@{resolved_username}" is private and Instagram did not return a downloadable profile picture.'
                if is_private
                else f'No high-resolution profile picture was found for "@{resolved_username}".'
            ),
        }

    edge_followed = user_obj.get("edge_followed_by")
    edge_follow = user_obj.get("edge_follow")
    edge_media = user_obj.get("edge_owner_to_timeline_media")
    follower_count = (
        edge_followed.get("count")
        if isinstance(edge_followed, dict) and isinstance(edge_followed.get("count"), int)
        else (user_obj.get("follower_count") if isinstance(user_obj.get("follower_count"), int) else None)
    )
    following_count = (
        edge_follow.get("count")
        if isinstance(edge_follow, dict) and isinstance(edge_follow.get("count"), int)
        else (user_obj.get("following_count") if isinstance(user_obj.get("following_count"), int) else None)
    )
    media_count = (
        edge_media.get("count")
        if isinstance(edge_media, dict) and isinstance(edge_media.get("count"), int)
        else (user_obj.get("media_count") if isinstance(user_obj.get("media_count"), int) else None)
    )

    dp_ext = _infer_ig_image_ext(best_pic["url"])
    proxy_token = register_proxy_job(
        media_url=best_pic["url"],
        title=f"{resolved_username}_instagram_dp",
        ext=dp_ext,
        suffix="hd",
        proxy_url=used_proxy,
        referer="https://www.instagram.com/",
        platform="instagram",
    )
    if not _has_hd_ig_pic(user_obj):
        print(
            f"[ig-dp] trace user={resolved_username} cookies={cookie_flags} ua_custom={bool(custom_ua)} "
            f"steps={'; '.join(trace_steps) or 'none'}"
        )
    print(
        f"[ig-dp] ok user={resolved_username} ep={winning_endpoint} "
        f"dim={best_pic.get('width')}x{best_pic.get('height')} ext={dp_ext} "
        f"proxy={_mask_proxy_for_log(used_proxy)} cookie_src={cookie_source}"
    )

    result_data = {
        "username": resolved_username,
        "fullName": user_obj.get("full_name").strip() if isinstance(user_obj.get("full_name"), str) else "",
        "bio": user_obj.get("biography").strip() if isinstance(user_obj.get("biography"), str) else "",
        "isPrivate": is_private,
        "isVerified": is_verified,
        "imageUrl": best_pic["url"],
        "proxyPath": f"/api/proxy?token={proxy_token}&dl=0",
        "format": dp_ext.upper(),
        "width": best_pic.get("width"),
        "height": best_pic.get("height"),
        "followerCount": follower_count,
        "followingCount": following_count,
        "mediaCount": media_count,
    }
    ig_dp_cache[cache_key] = {**result_data, "_proxyUrl": used_proxy}
    return {"success": True, "cached": False, "data": result_data}


@app.post("/api/extract", dependencies=[Depends(verify_api_key)])
async def extract_video(request: Request, payload: ExtractRequest):
    check_backend_rate_limit(request, "extract", max_requests=45, window_sec=60)
    url_str = str(payload.url).strip()
    platform = detect_platform(url_str, payload.platform)

    if platform not in ("facebook", "youtube", "instagram", "tiktok", "reddit"):
        raise HTTPException(
            status_code=400,
            detail="Unsupported URL. Please enter a valid Facebook, YouTube, Instagram, TikTok, or Reddit video link.",
        )

    canon_url = canonicalize_url(url_str)
    cache_key = f"{platform}:{canon_url}"
    if cache_key in extract_cache:
        return {"success": True, "cached": True, "data": extract_cache[cache_key]}

    lock = extract_locks.setdefault(cache_key, asyncio.Lock())
    try:
        async with lock:
            if cache_key in extract_cache:
                return {"success": True, "cached": True, "data": extract_cache[cache_key]}

            if platform == "youtube":
                proxy_candidates = get_youtube_proxy_candidates(max_tries=6)
                last_exc: Optional[Exception] = None
                data: Optional[dict[str, Any]] = None
                for idx, candidate_proxy in enumerate(proxy_candidates):
                    try:
                        data = await asyncio.to_thread(
                            extract_with_ytdlp, url_str, platform, candidate_proxy
                        )
                        break
                    except Exception as exc:
                        last_exc = exc
                        if candidate_proxy:
                            failed_proxies[candidate_proxy] = True
                        if idx < len(proxy_candidates) - 1 and is_retryable_youtube_error(str(exc)):
                            print(f"[warn] YouTube extract attempt {idx + 1} failed, trying next proxy: {exc}")
                            continue
                        raise
                if data is None and last_exc is not None:
                    raise last_exc
            else:
                explicit_proxy = (
                    validate_safe_proxy_url(payload.proxyUrl)
                    if payload.proxyUrl and payload.proxyUrl.strip()
                    else None
                )
                if platform == "reddit":
                    try:
                        data = await asyncio.to_thread(
                            extract_with_ytdlp,
                            url_str,
                            platform,
                            explicit_proxy or None,
                            None,
                            payload.cookies,
                            payload.userAgent,
                        )
                    except Exception:
                        data = await asyncio.to_thread(extract_reddit_fallback_sync, url_str, explicit_proxy or None)
                else:
                    data = await asyncio.to_thread(
                        extract_with_ytdlp,
                        url_str,
                        platform,
                        explicit_proxy or None,
                        None,
                        payload.cookies,
                        payload.userAgent,
                    )

            extract_cache[cache_key] = data
            return {"success": True, "cached": False, "data": data}
    except yt_dlp.utils.DownloadError as exc:
        msg = str(exc)
        if "Private" in msg or "login" in msg.lower() or "Sign in" in msg or "not a bot" in msg.lower():
            raise HTTPException(
                status_code=422,
                detail=f"This {platform.capitalize()} video is private, age-restricted, or temporarily blocked.",
            )
        raise HTTPException(
            status_code=422,
            detail=f"Unable to extract {platform.capitalize()} video link. Please verify the URL is public and valid.",
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Extraction failed: {str(exc)}")
    finally:
        if not lock.locked() and len(extract_locks) > 500:
            extract_locks.pop(cache_key, None)


async def probe_direct_media_ok(
    url: str,
    referer: Optional[str],
    custom_headers: Optional[dict[str, str]] = None,
) -> bool:
    if is_youtube_ip_bound(url):
        return False
    headers = build_upstream_headers(url, custom_headers=custom_headers, explicit_referer=referer, range_header="bytes=0-0")
    try:
        client = await get_shared_proxy_client(None)
        res = await client.get(url, headers=headers, timeout=3.5)
        ok = res.status_code < 400 or res.status_code == 206
        await res.aclose()
        return ok
    except Exception:
        return False


def make_browser_or_api_error(request: Request, status_code: int, message: str, dl: int = 1):
    accept = (request.headers.get("accept") or "").lower()
    if dl != 0 and "text/html" in accept:
        safe_msg = (
            message.replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
        )
        html = f"""<!doctype html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Download Error</title>
<style>body{{font-family:system-ui,-apple-system,sans-serif;background:#f8fafc;color:#0f172a;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;padding:16px}}
.card{{background:#fff;border:1px solid #e2e8f0;border-radius:16px;padding:24px;max-width:420px;text-align:center;box-shadow:0 8px 24px rgba(15,23,42,.06)}}
h1{{font-size:18px;margin:0 0 8px}}p{{font-size:14px;color:#475569;margin:0 0 18px;line-height:1.5}}
button{{background:#0f172a;color:#fff;border:0;border-radius:10px;padding:10px 18px;font-size:14px;font-weight:600;cursor:pointer}}</style>
</head><body><div class="card"><h1>Download Failed</h1><p>{safe_msg}</p><button onclick="history.back()">Go Back</button></div></body></html>"""
        return HTMLResponse(content=html, status_code=status_code)
    raise HTTPException(status_code=status_code, detail=message)


async def ensure_merge_job_ready(job_id: str, job: dict[str, Any]) -> tuple[str, str]:
    lock = merge_job_locks.setdefault(job_id, asyncio.Lock())
    async with lock:
        ready_path = job.get("ready_path")
        ready_ext = job.get("ready_ext") or "mp4"
        if ready_path and os.path.exists(ready_path) and os.path.getsize(ready_path) > 0:
            return ready_path, ready_ext

        try:
            await asyncio.wait_for(merge_semaphore.acquire(), timeout=120.0)
        except asyncio.TimeoutError as exc:
            raise HTTPException(
                status_code=503,
                detail="Server is busy processing other downloads. Please try again in a moment.",
            ) from exc

        use_proxy_for_direct = True
        video_url = job.get("video_url")
        audio_url = job.get("audio_url")
        proxy_url = job.get("proxy_url") if job.get("platform") == "youtube" else None
        if proxy_url and YOUTUBE_DIRECT_MEDIA_FIRST and video_url and audio_url:
            v_ok, a_ok = await asyncio.gather(
                probe_direct_media_ok(video_url, get_referer_for_url(video_url), job.get("video_headers")),
                probe_direct_media_ok(audio_url, get_referer_for_url(audio_url), job.get("audio_headers")),
            )
            if v_ok and a_ok:
                use_proxy_for_direct = False

        base_output_path = os.path.join(MERGED_DIR, f"{job_id}.{secrets.token_hex(4)}")
        try:
            final_output_path, actual_ext = await asyncio.to_thread(
                merge_media_to_faststart_file,
                job_id,
                job,
                base_output_path,
                use_proxy_for_direct,
            )
            job["ready_path"] = final_output_path
            job["ready_ext"] = actual_ext
            return final_output_path, actual_ext
        except subprocess.TimeoutExpired as exc:
            remove_file_quietly(f"{base_output_path}.mp4")
            remove_file_quietly(f"{base_output_path}.webm")
            remove_file_quietly(f"{base_output_path}.mkv")
            raise HTTPException(
                status_code=504,
                detail="FFmpeg merge timed out while processing the video. Please try again.",
            ) from exc
        except Exception as exc:
            remove_file_quietly(f"{base_output_path}.mp4")
            remove_file_quietly(f"{base_output_path}.webm")
            remove_file_quietly(f"{base_output_path}.mkv")
            raise HTTPException(
                status_code=502,
                detail=f"Failed to prepare video download: {str(exc)}",
            ) from exc
        finally:
            merge_semaphore.release()


@app.api_route("/api/merge/prepare", methods=["GET", "POST"])
async def prepare_merged_video(request: Request, token: str = Query(..., min_length=10)):
    check_backend_rate_limit(request, "merge_prepare", max_requests=60, window_sec=60)
    if not FFMPEG_PATH:
        raise HTTPException(
            status_code=503,
            detail="FFmpeg is not installed on the backend server.",
        )
    job_id = verify_signed_token(token, merge_jobs)
    job = merge_jobs.get(job_id)
    if not job:
        raise HTTPException(status_code=410, detail="Download link expired. Please fetch the video link again.")

    est_bytes = int(job.get("est_bytes") or 0)
    if est_bytes > MAX_MERGE_SIZE_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"This video exceeds the {MAX_MERGE_SIZE_MB} MB server merge limit.",
        )

    final_output_path, actual_ext = await ensure_merge_job_ready(job_id, job)
    return {
        "success": True,
        "ready": True,
        "ext": actual_ext,
        "sizeBytes": os.path.getsize(final_output_path),
    }


@app.api_route("/api/merge", methods=["GET", "HEAD"])
async def download_merged_video(
    request: Request,
    token: str = Query(..., min_length=10),
    dl: int = Query(default=1),
):
    check_backend_rate_limit(request, "merge_dl", max_requests=90, window_sec=60)
    if not FFMPEG_PATH:
        return make_browser_or_api_error(
            request,
            503,
            "FFmpeg is not installed on the backend server.",
            dl,
        )

    try:
        job_id = verify_signed_token(token, merge_jobs)
    except HTTPException as exc:
        return make_browser_or_api_error(request, exc.status_code, str(exc.detail), dl)

    job = merge_jobs.get(job_id)
    if not job:
        return make_browser_or_api_error(
            request,
            410,
            "Download link expired. Please fetch the video link again.",
            dl,
        )

    est_bytes = int(job.get("est_bytes") or 0)
    if est_bytes > MAX_MERGE_SIZE_BYTES:
        return make_browser_or_api_error(
            request,
            413,
            f"This video exceeds the {MAX_MERGE_SIZE_MB} MB server merge limit.",
            dl,
        )

    out_ext = (job.get("ready_ext") or job.get("out_ext") or "mp4").lower()
    if out_ext not in ("mp4", "webm", "mkv"):
        out_ext = "mp4"
    media_type = (
        "video/webm"
        if out_ext == "webm"
        else ("video/x-matroska" if out_ext == "mkv" else "video/mp4")
    )

    height = int(job.get("height") or 0)
    suffix = f"{height}p" if height > 0 else "HD"
    filename = sanitize_filename(job.get("title") or "SaveVibe_Video", suffix, out_ext)
    disposition = "attachment" if dl != 0 else "inline"

    base_headers = {
        "Content-Disposition": f'{disposition}; filename="{filename}"; filename*=UTF-8\'\'{quote(filename)}',
        "Cache-Control": "no-store",
        "X-Content-Type-Options": "nosniff",
    }

    if request.method == "HEAD":
        return Response(status_code=200, media_type=media_type, headers=base_headers)

    try:
        final_output_path, actual_ext = await ensure_merge_job_ready(job_id, job)
    except HTTPException as exc:
        return make_browser_or_api_error(request, exc.status_code, str(exc.detail), dl)

    actual_media_type = (
        "video/webm"
        if actual_ext == "webm"
        else ("video/x-matroska" if actual_ext == "mkv" else "video/mp4")
    )
    actual_filename = sanitize_filename(job.get("title") or "SaveVibe_Video", suffix, actual_ext)
    return FileResponse(
        path=final_output_path,
        media_type=actual_media_type,
        headers={
            "Content-Disposition": f'{disposition}; filename="{actual_filename}"; filename*=UTF-8\'\'{quote(actual_filename)}',
            "Cache-Control": "no-store",
            "X-Content-Type-Options": "nosniff",
            "Accept-Ranges": "bytes",
        },
    )


_proxy_clients_lock = asyncio.Lock()
_proxy_clients: dict[str, httpx.AsyncClient] = {}


async def get_shared_proxy_client(proxy_url: Optional[str]) -> httpx.AsyncClient:
    key = proxy_url or "__direct__"
    async with _proxy_clients_lock:
        client = _proxy_clients.get(key)
        if client is not None and not client.is_closed:
            return client
        client = httpx.AsyncClient(
            proxy=proxy_url,
            follow_redirects=True,
            timeout=httpx.Timeout(connect=8.0, read=25.0, write=20.0, pool=10.0),
            limits=httpx.Limits(max_connections=100, max_keepalive_connections=20, keepalive_expiry=30.0),
        )
        _proxy_clients[key] = client
        return client


@app.on_event("shutdown")
async def shutdown_shared_proxy_clients() -> None:
    async with _proxy_clients_lock:
        clients = list(_proxy_clients.values())
        _proxy_clients.clear()
    for client in clients:
        try:
            await client.aclose()
        except Exception:
            pass


async def close_proxy_stream(upstream: httpx.Response) -> None:
    try:
        await upstream.aclose()
    except Exception:
        pass


async def iter_proxy_bytes(upstream: httpx.Response):
    try:
        async for chunk in upstream.aiter_bytes(chunk_size=65536):
            if chunk:
                yield chunk
    finally:
        await close_proxy_stream(upstream)


async def iter_youtube_ranged_bytes(
    first_upstream: httpx.Response,
    first_end: int,
    total_bytes: int,
    media_url: str,
    base_headers: dict[str, str],
    proxy_url: Optional[str],
):
    chunk_span = 4 * 1024 * 1024
    offset = 0
    try:
        async for chunk in first_upstream.aiter_bytes(chunk_size=65536):
            if chunk:
                offset += len(chunk)
                yield chunk
    finally:
        await close_proxy_stream(first_upstream)

    if offset == 0:
        offset = first_end + 1

    client = await get_shared_proxy_client(proxy_url)
    while offset < total_bytes:
        end_byte = min(offset + chunk_span - 1, total_bytes - 1)
        r_headers = {**base_headers, "Range": f"bytes={offset}-{end_byte}"}
        chunk_res: Optional[httpx.Response] = None
        for _attempt in range(2):
            try:
                req = client.build_request("GET", media_url, headers=r_headers)
                candidate = await client.send(req, stream=True)
                if candidate.status_code in (200, 206):
                    chunk_res = candidate
                    break
                await close_proxy_stream(candidate)
            except Exception:
                chunk_res = None
        if chunk_res is None:
            break
        received_this_chunk = 0
        try:
            async for data in chunk_res.aiter_bytes(chunk_size=65536):
                if data:
                    received_this_chunk += len(data)
                    offset += len(data)
                    yield data
        finally:
            await close_proxy_stream(chunk_res)
        if received_this_chunk == 0:
            break


def refresh_youtube_stream_sync(
    original_url: str,
    format_id: Optional[str],
    is_audio: bool,
    exclude_proxy: Optional[str],
) -> Optional[dict[str, Any]]:
    proxy_candidates = get_youtube_proxy_candidates(max_tries=4, exclude_proxy=exclude_proxy)
    for idx, candidate_proxy in enumerate(proxy_candidates):
        ydl_opts: dict[str, Any] = {
            "quiet": True,
            "no_warnings": True,
            "skip_download": True,
            "noplaylist": True,
            "socket_timeout": 9 if candidate_proxy else 12,
            "retries": 1,
            "extractor_retries": 1,
            "nocheckcertificate": True,
            "geo_bypass": True,
            "remote_components": ["ejs:github"],
            "format_sort": ["vcodec:h264", "acodec:aac", "ext:mp4:m4a"],
            "http_headers": {
                "User-Agent": DEFAULT_USER_AGENT,
                "Accept-Language": "en-US,en;q=0.9",
            },
        }
        if candidate_proxy:
            ydl_opts["proxy"] = candidate_proxy
        if idx > 0:
            ydl_opts["extractor_args"] = {
                "youtube": {"player_client": ["android_vr", "tv", "web_embedded", "web"]}
            }
        if NODE_PATH:
            ydl_opts["js_runtimes"] = {"node": {}}
        if ACTIVE_COOKIE_FILE and os.path.exists(ACTIVE_COOKIE_FILE):
            ydl_opts["cookiefile"] = ACTIVE_COOKIE_FILE

        try:
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                info = ydl.extract_info(original_url, download=False)
            if not info:
                continue
            formats = info.get("formats") or []
            info_hdrs = sanitize_job_headers(info.get("http_headers"))
            chosen = None
            if format_id:
                chosen = next((f for f in formats if str(f.get("format_id") or "") == format_id and is_direct_http_protocol(f)), None)
            if chosen is None:
                if is_audio:
                    audio_fmts = [f for f in formats if is_audio_only(f, allow_dash_hls=False)]
                    chosen = next((f for f in audio_fmts if is_mp4_compatible_audio(f)), audio_fmts[0] if audio_fmts else None)
                else:
                    prog_fmts = [f for f in formats if is_confirmed_progressive(f, "youtube")]
                    chosen = prog_fmts[-1] if prog_fmts else None
            if chosen and chosen.get("url"):
                return {
                    "media_url": chosen["url"],
                    "proxy_url": candidate_proxy,
                    "http_headers": sanitize_job_headers(chosen.get("http_headers")) or info_hdrs,
                }
        except Exception:
            if candidate_proxy:
                failed_proxies[candidate_proxy] = True
            continue
    return None


@app.api_route("/api/proxy", methods=["GET", "HEAD"])
async def proxy_media_stream(
    request: Request,
    token: str = Query(..., min_length=10),
    dl: int = Query(default=1),
):
    check_backend_rate_limit(request, "proxy", max_requests=90, window_sec=60)
    try:
        job_id = verify_signed_token(token, proxy_jobs)
    except HTTPException as exc:
        return make_browser_or_api_error(request, exc.status_code, str(exc.detail), dl)

    job = proxy_jobs.get(job_id)
    if not job:
        return make_browser_or_api_error(
            request,
            410,
            "Download link expired. Please fetch the video link again.",
            dl,
        )

    media_url = job["media_url"]
    proxy_url = job.get("proxy_url")
    referer = job.get("referer") or get_referer_for_url(media_url)
    is_youtube = (job.get("platform") == "youtube") or ("googlevideo.com" in media_url.lower())
    range_header = request.headers.get("range")
    use_yt_chunked = (
        request.method == "GET"
        and not range_header
        and is_youtube
        and "googlevideo.com" in media_url.lower()
    )
    chunk_span = 4 * 1024 * 1024
    initial_range = f"bytes=0-{chunk_span - 1}" if use_yt_chunked else range_header

    headers = build_upstream_headers(
        media_url,
        custom_headers=job.get("http_headers"),
        explicit_referer=referer,
        range_header=initial_range,
    )

    upstream: Optional[httpx.Response] = None
    active_proxy: Optional[str] = proxy_url
    upstream_method = "HEAD" if request.method == "HEAD" else "GET"

    # Only try direct first when the YouTube URL is NOT IP-locked to a residential proxy
    if (
        proxy_url
        and YOUTUBE_DIRECT_MEDIA_FIRST
        and is_youtube
        and not is_youtube_ip_bound(media_url)
    ):
        try:
            direct_client = await get_shared_proxy_client(None)
            req = direct_client.build_request(upstream_method, media_url, headers=headers)
            candidate = await asyncio.wait_for(direct_client.send(req, stream=True), timeout=3.5)
            if request.method == "HEAD" and candidate.status_code in (403, 405, 501):
                await close_proxy_stream(candidate)
                probe_headers = {**headers, "Range": "bytes=0-0"}
                req = direct_client.build_request("GET", media_url, headers=probe_headers)
                candidate = await asyncio.wait_for(direct_client.send(req, stream=True), timeout=3.5)
            ctype = (candidate.headers.get("content-type") or "").lower()
            if (candidate.status_code < 400 or candidate.status_code == 206) and "text/html" not in ctype:
                upstream = candidate
                active_proxy = None
            else:
                await close_proxy_stream(candidate)
        except Exception:
            upstream = None

    if upstream is None:
        client = await get_shared_proxy_client(proxy_url)
        try:
            req = client.build_request(upstream_method, media_url, headers=headers)
            upstream = await client.send(req, stream=True)
            if request.method == "HEAD" and upstream.status_code in (403, 405, 501):
                await close_proxy_stream(upstream)
                probe_headers = {**headers, "Range": "bytes=0-0"}
                req = client.build_request("GET", media_url, headers=probe_headers)
                upstream = await client.send(req, stream=True)
        except Exception as exc:
            upstream = None
            if proxy_url:
                failed_proxies[proxy_url] = True
            if not (is_youtube and job.get("original_url")):
                return make_browser_or_api_error(
                    request,
                    502,
                    f"Failed to stream media via proxy: {str(exc)}",
                    dl,
                )

    # Auto-recover expired/403/failed YouTube streams using a fresh proxy or alternate client
    if is_youtube and job.get("original_url") and (
        upstream is None
        or (upstream.status_code >= 400 and upstream.status_code != 206)
        or "text/html" in (upstream.headers.get("content-type") or "").lower()
    ):
        if upstream is not None:
            await close_proxy_stream(upstream)
            upstream = None
        if proxy_url:
            failed_proxies[proxy_url] = True
        refreshed = await asyncio.to_thread(
            refresh_youtube_stream_sync,
            job["original_url"],
            job.get("format_id"),
            bool(job.get("is_audio")),
            proxy_url,
        )
        if refreshed:
            media_url = refreshed["media_url"]
            active_proxy = refreshed["proxy_url"]
            job["media_url"] = media_url
            job["proxy_url"] = active_proxy
            job["http_headers"] = refreshed["http_headers"]
            headers = build_upstream_headers(
                media_url,
                custom_headers=refreshed["http_headers"],
                explicit_referer=referer,
                range_header=initial_range,
            )
            client = await get_shared_proxy_client(active_proxy)
            try:
                req = client.build_request(upstream_method, media_url, headers=headers)
                upstream = await client.send(req, stream=True)
            except Exception as exc:
                return make_browser_or_api_error(
                    request,
                    502,
                    f"Failed to stream media via proxy: {str(exc)}",
                    dl,
                )

    if upstream is None:
        return make_browser_or_api_error(
            request,
            502,
            "Failed to connect to media source. Please fetch the link again.",
            dl,
        )

    upstream_ctype = (upstream.headers.get("content-type") or "").lower()
    if (upstream.status_code >= 400 and upstream.status_code != 206) or "text/html" in upstream_ctype or "application/json" in upstream_ctype:
        status_code = 410 if upstream.status_code in (403, 404) else 502
        upstream_status = upstream.status_code
        await close_proxy_stream(upstream)
        return make_browser_or_api_error(
            request,
            status_code,
            f"Media source returned HTTP {upstream_status}. Please fetch the link again.",
            dl,
        )

    ext = (job.get("ext") or "mp4").lower()
    default_mime_map = {
        "m4a": "audio/mp4",
        "mp3": "audio/mpeg",
        "webm": "video/webm",
        "mkv": "video/x-matroska",
        "jpg": "image/jpeg",
        "jpeg": "image/jpeg",
        "png": "image/png",
        "webp": "image/webp",
        "avif": "image/avif",
        "gif": "image/gif",
    }
    default_mime = default_mime_map.get(ext, "video/mp4")
    content_type = upstream.headers.get("content-type") or default_mime
    if "octet-stream" in content_type.lower():
        content_type = default_mime

    filename = sanitize_filename(
        job.get("title") or "SaveVibe_Video",
        job.get("suffix") or "",
        ext,
    )
    disposition = "attachment" if dl != 0 else "inline"

    resp_headers: dict[str, str] = {
        "Content-Disposition": f'{disposition}; filename="{filename}"; filename*=UTF-8\'\'{quote(filename)}',
        "Cache-Control": "private, max-age=300",
        "X-Content-Type-Options": "nosniff",
        "Accept-Ranges": upstream.headers.get("accept-ranges") or "bytes",
    }
    if upstream.headers.get("content-length"):
        resp_headers["Content-Length"] = upstream.headers["content-length"]
    if upstream.headers.get("content-range"):
        resp_headers["Content-Range"] = upstream.headers["content-range"]

    if request.method == "HEAD":
        status_code = upstream.status_code
        content_range = upstream.headers.get("content-range")
        if status_code == 206 and content_range:
            match = re.search(r"/(\d+)$", content_range)
            if match:
                resp_headers["Content-Length"] = match.group(1)
                resp_headers.pop("Content-Range", None)
                status_code = 200
        await close_proxy_stream(upstream)
        return Response(
            status_code=status_code,
            media_type=content_type,
            headers=resp_headers,
        )

    # Seamless chunked Range streaming for YouTube full-file downloads (avoids throttling)
    if use_yt_chunked and upstream.status_code == 206:
        cr = upstream.headers.get("content-range") or ""
        match = re.search(r"bytes\s+\d+-(\d+)/(\d+)", cr)
        if match:
            first_end = int(match.group(1))
            total_bytes = int(match.group(2))
            resp_headers["Content-Length"] = str(total_bytes)
            resp_headers.pop("Content-Range", None)
            return StreamingResponse(
                iter_youtube_ranged_bytes(upstream, first_end, total_bytes, media_url, headers, active_proxy),
                status_code=200,
                media_type=content_type,
                headers=resp_headers,
            )

    return StreamingResponse(
        iter_proxy_bytes(upstream),
        status_code=upstream.status_code,
        media_type=content_type,
        headers=resp_headers,
        background=BackgroundTask(close_proxy_stream, upstream),
    )


# ---------------------------------------------------------------------------
# Audiomack MP3 Downloader (yt-dlp metadata extractor + signed MP3 pipeline)
# ---------------------------------------------------------------------------

AUDIOMACK_DIR = "/tmp/savevibe_audiomack"
audiomack_cache: TTLCache[str, dict[str, Any]] = TTLCache(maxsize=300, ttl=240)
audiomack_locks: dict[str, asyncio.Lock] = {}
audiomack_audio_jobs: TTLCache[str, dict[str, Any]] = TTLCache(maxsize=500, ttl=600)
audiomack_audio_locks: dict[str, asyncio.Lock] = {}


class AudiomackRequest(BaseModel):
    url: HttpUrl
    proxyUrl: Optional[str] = None
    cookies: Optional[str] = None
    userAgent: Optional[str] = None


def is_allowed_audiomack_host(hostname: str) -> bool:
    return _is_allowed_host_or_subdomain(hostname, "audiomack.com")


def format_duration_mmss(seconds: Any) -> str:
    if seconds is None:
        return "00:00"
    try:
        total = int(round(float(seconds)))
        if total <= 0:
            return "00:00"
        hours, remainder = divmod(total, 3600)
        mins, secs = divmod(remainder, 60)
        if hours > 0:
            return f"{hours}:{mins:02d}:{secs:02d}"
        return f"{mins:02d}:{secs:02d}"
    except (ValueError, TypeError):
        return "00:00"


def _cleanup_old_audiomack_files(max_age_seconds: int = 300, max_files: int = 12) -> None:
    if not os.path.isdir(AUDIOMACK_DIR):
        return
    now = time.time()
    entries: list[tuple[float, str]] = []
    for fname in os.listdir(AUDIOMACK_DIR):
        fpath = os.path.join(AUDIOMACK_DIR, fname)
        if not os.path.isfile(fpath):
            continue
        try:
            mtime = os.path.getmtime(fpath)
            if now - mtime > max_age_seconds:
                os.remove(fpath)
            else:
                entries.append((mtime, fpath))
        except OSError:
            pass
    if len(entries) > max_files:
        entries.sort(key=lambda item: item[0])
        for _, old_path in entries[: len(entries) - max_files]:
            try:
                os.remove(old_path)
            except OSError:
                pass


def _register_audiomack_audio_job(
    *,
    original_url: str,
    media_url: str,
    title: str,
    artist: str,
    album: str,
    bitrate_kbps: int,
    proxy_url: Optional[str],
    http_headers: Optional[dict[str, str]],
) -> str:
    seed = f"am_mp3|{original_url}|{media_url}|{bitrate_kbps}|{proxy_url or ''}"
    job_id = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:20]
    existing = audiomack_audio_jobs.get(job_id)
    ready_path = (
        existing.get("ready_path")
        if existing and existing.get("ready_path") and os.path.exists(existing["ready_path"])
        else None
    )
    audiomack_audio_jobs[job_id] = {
        "original_url": original_url,
        "media_url": media_url,
        "title": title,
        "artist": artist,
        "album": album,
        "bitrate_kbps": max(64, min(320, int(bitrate_kbps or 320))),
        "proxy_url": proxy_url,
        "http_headers": sanitize_job_headers(http_headers),
        "ready_path": ready_path,
        "created_at": time.time(),
    }
    return sign_job_id(job_id)


def _extract_featuring_artists(title: str, base_artist: str, info: dict[str, Any]) -> list[str]:
    found: list[str] = []
    seen = {base_artist.strip().lower()} if base_artist.strip() else set()

    def _add(raw_name: str) -> None:
        cleaned = raw_name.strip(" ()[]-–—.,;&")
        if not cleaned:
            return
        key = cleaned.lower()
        if key not in seen:
            seen.add(key)
            found.append(cleaned)

    raw_artists = info.get("artists")
    if isinstance(raw_artists, list):
        for a in raw_artists:
            if isinstance(a, str):
                _add(a)

    feat_match = re.search(r"(?:\(|\[|\s)(?:feat\.?|ft\.?|featuring)\s+([^)\]]+)", title, flags=re.IGNORECASE)
    if feat_match:
        chunk = feat_match.group(1)
        for part in re.split(r"\s*(?:,|&|\band\b|\bx\b)\s*", chunk, flags=re.IGNORECASE):
            _add(part)

    return found[:8]


def _pick_best_audiomack_cover(info: dict[str, Any], fallback_info: Optional[dict[str, Any]] = None) -> tuple[str, Optional[int], Optional[int]]:
    candidates: list[dict[str, Any]] = []
    for source in (info, fallback_info):
        if not isinstance(source, dict):
            continue
        thumbs = source.get("thumbnails")
        if isinstance(thumbs, list):
            for t in thumbs:
                if isinstance(t, dict) and isinstance(t.get("url"), str) and t["url"].startswith(("http://", "https://")):
                    candidates.append(t)
        thumb = source.get("thumbnail")
        if isinstance(thumb, str) and thumb.startswith(("http://", "https://")):
            candidates.append({"url": thumb, "width": 0, "height": 0, "preference": -1})

    if not candidates:
        return "", None, None

    candidates.sort(
        key=lambda t: (
            int(t.get("width") or 0) * int(t.get("height") or 0),
            int(t.get("width") or 0),
            int(t.get("preference") or 0),
        ),
        reverse=True,
    )
    best = candidates[0]
    url = str(best["url"]).strip()
    width = int(best["width"]) if isinstance(best.get("width"), (int, float)) and best.get("width") > 0 else None
    height = int(best["height"]) if isinstance(best.get("height"), (int, float)) and best.get("height") > 0 else None

    # Request higher-res cover art from assets.audiomack.com when query is unsigned and small
    try:
        parsed = urlparse(url)
        host = (parsed.hostname or "").lower()
        if host.endswith("audiomack.com") and parsed.query:
            qs = parse_qsl(parsed.query, keep_blank_values=True)
            lower_keys = {k.lower() for k, _ in qs}
            if not (lower_keys & {"signature", "expires", "policy", "token", "key-pair-id"}):
                new_qs = []
                upgraded = False
                for k, v in qs:
                    if k.lower() in ("width", "height") and v.isdigit() and int(v) < 1000:
                        new_qs.append((k, "1000"))
                        upgraded = True
                    else:
                        new_qs.append((k, v))
                if upgraded:
                    url = urlunparse((parsed.scheme, parsed.netloc, parsed.path, parsed.params, urlencode(new_qs), ""))
                    width = width or 1000
                    height = height or 1000
    except Exception:
        pass

    return url, width, height


def _infer_cover_ext(url: str) -> str:
    try:
        path = urlparse(url).path.lower()
        if path.endswith(".png"):
            return "png"
        if path.endswith(".webp"):
            return "webp"
    except Exception:
        pass
    return "jpg"


def _audiomack_audio_sort_key(fmt: dict[str, Any]) -> tuple[int, int, float, int]:
    ext = (fmt.get("ext") or "").lower()
    acodec = (fmt.get("acodec") or "").lower()
    is_direct = 1 if is_direct_http_protocol(fmt) else 0
    if ext == "flac" or "flac" in acodec:
        codec_rank = 5
    elif ext == "wav" or "pcm" in acodec:
        codec_rank = 4
    elif ext == "mp3" or "mp3" in acodec:
        codec_rank = 3
    elif ext in ("m4a", "mp4", "aac") or any(k in acodec for k in ("mp4a", "aac")):
        codec_rank = 2
    else:
        codec_rank = 1
    bitrate = float(fmt.get("abr") or fmt.get("tbr") or 0.0)
    return (codec_rank, is_direct, bitrate, int(fmt.get("asr") or 0))


def _build_audiomack_track_payload(
    entry: dict[str, Any],
    *,
    fallback_url: str,
    proxy_url: Optional[str],
    parent_album: str = "",
    parent_cover_url: str = "",
    parent_cover_w: Optional[int] = None,
    parent_cover_h: Optional[int] = None,
) -> Optional[dict[str, Any]]:
    track_url = str(entry.get("webpage_url") or fallback_url or "").strip()
    if not track_url:
        return None

    title = str(entry.get("track") or entry.get("title") or "Audiomack Track").strip()
    title = re.sub(r"\s+", " ", title)[:180]

    artist = str(
        entry.get("artist")
        or entry.get("creator")
        or entry.get("uploader")
        or entry.get("album_artist")
        or entry.get("uploader_id")
        or "Unknown Artist"
    ).strip()
    artist = re.sub(r"\s+", " ", artist)[:140]

    featuring = _extract_featuring_artists(title, artist, entry)
    album = str(
        entry.get("album")
        or parent_album
        or entry.get("playlist_title")
        or entry.get("playlist")
        or ""
    ).strip()[:160]

    raw_duration = entry.get("duration")
    duration_seconds = int(round(float(raw_duration))) if isinstance(raw_duration, (int, float)) and raw_duration > 0 else 0
    duration_label = format_duration_mmss(duration_seconds)

    cover_url, cover_w, cover_h = _pick_best_audiomack_cover(entry)
    if not cover_url and parent_cover_url:
        cover_url, cover_w, cover_h = parent_cover_url, parent_cover_w, parent_cover_h

    cover_proxy_path = ""
    cover_download_path = ""
    cover_ext = _infer_cover_ext(cover_url) if cover_url else "jpg"
    if cover_url:
        cover_token = register_proxy_job(
            media_url=cover_url,
            title=f"{artist}_{title}" if artist else title,
            ext=cover_ext,
            suffix="cover",
            proxy_url=proxy_url,
            referer="https://audiomack.com/",
            original_url=track_url,
            platform="audiomack",
            is_audio=False,
        )
        cover_proxy_path = f"/api/proxy?token={cover_token}&dl=0"
        cover_download_path = f"/api/proxy?token={cover_token}&dl=1"

    raw_formats = entry.get("formats") or []
    if not raw_formats and entry.get("url"):
        raw_formats = [entry]

    audio_formats = [
        f
        for f in raw_formats
        if isinstance(f, dict)
        and isinstance(f.get("url"), str)
        and f["url"].startswith(("http://", "https://"))
        and (
            (f.get("vcodec") or "").lower() in ("", "none")
            or (f.get("ext") or "").lower() in ("mp3", "m4a", "aac", "flac", "wav", "ogg", "opus", "mp4")
        )
    ]

    if not audio_formats:
        return None

    # Sort highest quality first
    audio_formats.sort(key=_audiomack_audio_sort_key, reverse=True)
    direct_formats = [f for f in audio_formats if is_direct_http_protocol(f)]
    hls_formats = [f for f in audio_formats if not is_direct_http_protocol(f)]

    info_headers = sanitize_job_headers(entry.get("http_headers"))
    download_options: list[dict[str, Any]] = []
    seen_option_keys: set[str] = set()
    play_proxy_path = ""

    # 1. Pick live playable direct stream (prefer progressive MP3 / M4A)
    best_direct = direct_formats[0] if direct_formats else None
    if best_direct:
        bd_ext = (best_direct.get("ext") or "mp3").lower()
        if bd_ext == "mp4":
            bd_ext = "m4a"
        bd_token = register_proxy_job(
            media_url=best_direct["url"],
            title=f"{artist} - {title}" if artist else title,
            ext=bd_ext,
            suffix="audio",
            proxy_url=proxy_url,
            referer="https://audiomack.com/",
            http_headers=best_direct.get("http_headers") or info_headers,
            original_url=track_url,
            platform="audiomack",
            format_id=str(best_direct.get("format_id") or ""),
            is_audio=True,
        )
        play_proxy_path = f"/api/proxy?token={bd_token}&dl=0"

    # 2. If server FFmpeg is available and best source is HLS or non-MP3, expose highest-quality 320kbps MP3 option
    best_any = audio_formats[0]
    best_any_ext = (best_any.get("ext") or "").lower()
    best_any_bitrate = int(round(float(best_any.get("abr") or best_any.get("tbr") or 0)))

    if FFMPEG_PATH and (not best_direct or best_any_ext != "mp3" or not is_direct_http_protocol(best_any)):
        target_kbps = 320 if best_any_bitrate == 0 or best_any_bitrate >= 220 else (256 if best_any_bitrate >= 180 else 192)
        mp3_token = _register_audiomack_audio_job(
            original_url=track_url,
            media_url=best_any["url"],
            title=title,
            artist=artist,
            album=album,
            bitrate_kbps=target_kbps,
            proxy_url=proxy_url,
            http_headers=best_any.get("http_headers") or info_headers,
        )
        est_bytes = int((duration_seconds * target_kbps * 1000) / 8) if duration_seconds > 0 else 0
        mp3_path = f"/api/audiomack-audio?token={mp3_token}&dl=1"
        mp3_play_path = f"/api/audiomack-audio?token={mp3_token}&dl=0"
        if not play_proxy_path:
            play_proxy_path = mp3_play_path
        download_options.append(
            {
                "id": f"mp3_{target_kbps}",
                "label": f"MP3 {target_kbps} kbps (Highest Quality)",
                "format": "MP3",
                "bitrate": target_kbps,
                "size": format_filesize(est_bytes) or f"{target_kbps} kbps",
                "proxyPath": mp3_play_path,
                "downloadPath": mp3_path,
                "isHighest": True,
                "isMp3": True,
            }
        )
        seen_option_keys.add(f"mp3_{target_kbps}")

    # 3. Add direct progressive formats sorted highest quality first
    for f in direct_formats:
        ext = (f.get("ext") or "mp3").lower()
        if ext == "mp4":
            ext = "m4a"
        kbps = int(round(float(f.get("abr") or f.get("tbr") or 0)))
        opt_key = f"{ext}_{kbps}"
        if opt_key in seen_option_keys:
            continue
        seen_option_keys.add(opt_key)

        tok = register_proxy_job(
            media_url=f["url"],
            title=f"{artist} - {title}" if artist else title,
            ext=ext,
            suffix=f"{kbps}k" if kbps > 0 else "original",
            proxy_url=proxy_url,
            referer="https://audiomack.com/",
            http_headers=f.get("http_headers") or info_headers,
            original_url=track_url,
            platform="audiomack",
            format_id=str(f.get("format_id") or ""),
            is_audio=True,
        )
        raw_size = f.get("filesize") or f.get("filesize_approx")
        est_size = raw_size or (int((duration_seconds * kbps * 1000) / 8) if (duration_seconds > 0 and kbps > 0) else 0)
        quality_text = f"{ext.upper()} {kbps} kbps" if kbps > 0 else f"{ext.upper()} (Original)"
        is_highest = len(download_options) == 0
        if is_highest:
            quality_text = f"{quality_text} (Highest Quality)"
        download_options.append(
            {
                "id": f"direct_{str(f.get('format_id') or len(download_options))}",
                "label": quality_text,
                "format": ext.upper(),
                "bitrate": kbps or None,
                "size": format_filesize(est_size) or f"Original {ext.upper()}",
                "proxyPath": f"/api/proxy?token={tok}&dl=0",
                "downloadPath": f"/api/proxy?token={tok}&dl=1",
                "isHighest": is_highest,
                "isMp3": ext == "mp3",
            }
        )
        if len(download_options) >= 5:
            break

    # 4. Also add fallback 128 kbps MP3 conversion option if only 320/256 exists and FFmpeg is available
    if FFMPEG_PATH and not download_options and hls_formats:
        top_hls = hls_formats[0]
        mp3_token = _register_audiomack_audio_job(
            original_url=track_url,
            media_url=top_hls["url"],
            title=title,
            artist=artist,
            album=album,
            bitrate_kbps=192,
            proxy_url=proxy_url,
            http_headers=top_hls.get("http_headers") or info_headers,
        )
        play_proxy_path = f"/api/audiomack-audio?token={mp3_token}&dl=0"
        download_options.append(
            {
                "id": "mp3_192",
                "label": "MP3 192 kbps (Highest Quality)",
                "format": "MP3",
                "bitrate": 192,
                "size": format_filesize(int((duration_seconds * 192 * 1000) / 8)) if duration_seconds > 0 else "192 kbps",
                "proxyPath": play_proxy_path,
                "downloadPath": f"/api/audiomack-audio?token={mp3_token}&dl=1",
                "isHighest": True,
                "isMp3": True,
            }
        )

    if not download_options:
        return None

    return {
        "id": str(entry.get("id") or hashlib.sha1(track_url.encode("utf-8")).hexdigest()[:12]),
        "url": track_url,
        "title": title,
        "artist": artist,
        "featuring": featuring,
        "album": album,
        "duration": duration_label,
        "durationSeconds": duration_seconds,
        "coverUrl": cover_url,
        "coverProxyPath": cover_proxy_path,
        "coverDownloadPath": cover_download_path,
        "coverExt": cover_ext.upper(),
        "coverWidth": cover_w,
        "coverHeight": cover_h,
        "playProxyPath": play_proxy_path or download_options[0]["proxyPath"],
        "bestDownload": download_options[0],
        "formats": download_options,
    }


AUDIOMACK_API_BASE = "https://api.audiomack.com/v1"
_AUDIOMACK_SAFE_SEG_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_AUDIOMACK_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


class AudiomackExtractionError(Exception):
    def __init__(self, status_code: int, code: str, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.code = code
        self.detail = detail


def _get_audiomack_oauth_creds() -> tuple[str, str]:
    consumer_key = os.getenv("AUDIOMACK_CONSUMER_KEY", "").strip()
    consumer_secret = os.getenv("AUDIOMACK_CONSUMER_SECRET", "").strip()
    return consumer_key, consumer_secret


def _oauth_percent_encode(value: Any) -> str:
    return quote(str(value), safe="-._~")


def _normalize_oauth_base_url(url: str) -> str:
    parsed = urlparse(url)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    port = parsed.port
    if (scheme == "http" and port == 80) or (scheme == "https" and port == 443) or port is None:
        netloc = host
    else:
        netloc = f"{host}:{port}"
    return urlunparse((scheme, netloc, parsed.path or "/", "", "", ""))


def _build_audiomack_oauth_header(
    method: str,
    url: str,
    *,
    consumer_key: str,
    consumer_secret: str,
    query_params: Optional[dict[str, Any]] = None,
    form_params: Optional[dict[str, Any]] = None,
) -> str:
    oauth_params: dict[str, str] = {
        "oauth_consumer_key": consumer_key,
        "oauth_nonce": secrets.token_hex(16),
        "oauth_signature_method": "HMAC-SHA1",
        "oauth_timestamp": str(int(time.time())),
        "oauth_version": "1.0",
    }

    sig_pairs: list[tuple[str, str]] = []
    for src in (oauth_params, query_params or {}, form_params or {}):
        for k, v in src.items():
            if v is None:
                continue
            sig_pairs.append((_oauth_percent_encode(k), _oauth_percent_encode(v)))
    sig_pairs.sort(key=lambda item: (item[0], item[1]))
    param_string = "&".join(f"{k}={v}" for k, v in sig_pairs)

    base_url = _normalize_oauth_base_url(url)
    base_string = "&".join(
        [
            _oauth_percent_encode(method.upper()),
            _oauth_percent_encode(base_url),
            _oauth_percent_encode(param_string),
        ]
    )
    signing_key = f"{_oauth_percent_encode(consumer_secret)}&".encode("utf-8")
    digest = hmac.new(signing_key, base_string.encode("utf-8"), hashlib.sha1).digest()
    oauth_params["oauth_signature"] = base64.b64encode(digest).decode("ascii")

    header_parts = [
        f'{_oauth_percent_encode(k)}="{_oauth_percent_encode(v)}"'
        for k, v in sorted(oauth_params.items())
    ]
    return "OAuth " + ", ".join(header_parts)


def _parse_audiomack_url(url_str: str) -> Optional[dict[str, str]]:
    parsed = urlparse(url_str.strip())
    if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname:
        return None
    if not is_allowed_audiomack_host(parsed.hostname):
        return None
    segments = [seg for seg in parsed.path.split("/") if seg]
    if not segments:
        return None

    kind = ""
    artist = ""
    slug = ""
    if len(segments) >= 3 and segments[1].lower() in ("song", "album", "playlist"):
        artist, kind, slug = segments[0], segments[1].lower(), segments[2]
    elif len(segments) >= 4 and segments[1].lower() == "embed" and segments[2].lower() in ("song", "album", "playlist"):
        artist, kind, slug = segments[0], segments[2].lower(), segments[3]
    elif len(segments) >= 4 and segments[0].lower() == "embed" and segments[1].lower() in ("song", "album", "playlist"):
        kind, artist, slug = segments[1].lower(), segments[2], segments[3]
    else:
        return None

    if (
        not (_AUDIOMACK_SAFE_SEG_RE.match(artist) and _AUDIOMACK_SAFE_SEG_RE.match(slug))
        or artist in (".", "..")
        or slug in (".", "..")
        or ".." in artist
        or ".." in slug
    ):
        return None
    return {"kind": kind, "artist": artist, "slug": slug}


def _parse_iso8601_duration(value: Any) -> int:
    if isinstance(value, (int, float)) and value > 0:
        return int(round(float(value)))
    if not isinstance(value, str):
        return 0
    text = value.strip()
    if text.isdigit():
        return int(text)
    match = re.fullmatch(
        r"P(?:(?P<days>\d+)D)?(?:T(?:(?P<hours>\d+)H)?(?:(?P<minutes>\d+)M)?(?:(?P<seconds>\d+(?:\.\d+)?)S)?)?",
        text,
        flags=re.IGNORECASE,
    )
    if not match:
        return 0
    days = int(match.group("days") or 0)
    hours = int(match.group("hours") or 0)
    minutes = int(match.group("minutes") or 0)
    seconds = float(match.group("seconds") or 0.0)
    total = days * 86400 + hours * 3600 + minutes * 60 + seconds
    return int(round(total)) if total > 0 else 0


def _fetch_audiomack_ld_json(
    url_str: str,
    proxy_url: Optional[str] = None,
    user_agent: Optional[str] = None,
) -> dict[str, Any]:
    html_text = ""
    safe_ua = _sanitize_header_value(user_agent)
    proxies = {"http": proxy_url, "https": proxy_url} if proxy_url else None
    try:
        res = curl_requests.get(
            url_str,
            impersonate="chrome",
            timeout=15,
            allow_redirects=True,
            proxies=proxies,
        )
        if res.status_code == 200 and res.text:
            html_text = res.text
    except Exception:
        html_text = ""

    if not html_text:
        try:
            http_timeout = httpx.Timeout(connect=8.0, read=12.0, write=8.0, pool=8.0)
            with httpx.Client(proxy=proxy_url, follow_redirects=True, timeout=http_timeout) as client:
                res = client.get(
                    url_str,
                    headers={
                        "User-Agent": safe_ua or DEFAULT_USER_AGENT,
                        "Accept-Language": "en-US,en;q=0.9",
                    },
                )
                if res.status_code == 200 and res.text:
                    html_text = res.text
        except Exception:
            return {}

    for raw_block in re.findall(r'<script[^>]*type=["\']application/ld\+json["\'][^>]*>(.*?)</script>', html_text, flags=re.S | re.I):
        try:
            parsed = json.loads(html_lib.unescape(raw_block.strip()))
        except Exception:
            continue
        candidates = parsed if isinstance(parsed, list) else [parsed]
        for obj in candidates:
            if not isinstance(obj, dict):
                continue
            obj_type = str(obj.get("@type") or "").lower()
            if obj_type not in ("musicrecording", "musicalbum", "musicplaylist"):
                continue
            artist_obj = obj.get("byArtist")
            artist_name = ""
            if isinstance(artist_obj, dict):
                artist_name = str(artist_obj.get("name") or "").strip()
            elif isinstance(artist_obj, list) and artist_obj and isinstance(artist_obj[0], dict):
                artist_name = str(artist_obj[0].get("name") or "").strip()
            album_obj = obj.get("inAlbum")
            album_name = str(album_obj.get("name") or "").strip() if isinstance(album_obj, dict) else ""
            image_val = obj.get("image")
            cover_url = ""
            if isinstance(image_val, str) and image_val.startswith(("http://", "https://")):
                cover_url = image_val.strip()
            elif isinstance(image_val, list) and image_val and isinstance(image_val[0], str):
                if image_val[0].startswith(("http://", "https://")):
                    cover_url = image_val[0].strip()
            return {
                "title": str(obj.get("name") or "").strip(),
                "artist": artist_name,
                "album": album_name,
                "duration": _parse_iso8601_duration(obj.get("duration")),
                "cover_url": cover_url,
            }
    return {}


def _audiomack_v1_request(
    method: str,
    api_path: str,
    *,
    query_params: Optional[dict[str, Any]] = None,
    form_params: Optional[dict[str, Any]] = None,
    proxy_url: Optional[str] = None,
    user_agent: Optional[str] = None,
) -> dict[str, Any]:
    consumer_key, consumer_secret = _get_audiomack_oauth_creds()
    if not consumer_key or not consumer_secret:
        raise AudiomackExtractionError(
            503,
            "missing_credentials",
            "Audiomack API credentials are not configured on the backend. Please set AUDIOMACK_CONSUMER_KEY and AUDIOMACK_CONSUMER_SECRET.",
        )
    if not api_path.startswith("/") or ".." in api_path or "\r" in api_path or "\n" in api_path:
        raise AudiomackExtractionError(400, "invalid_path", "Invalid Audiomack API path.")

    url = f"{AUDIOMACK_API_BASE}{api_path}"
    safe_ua = _sanitize_header_value(user_agent)
    auth_header = _build_audiomack_oauth_header(
        method,
        url,
        consumer_key=consumer_key,
        consumer_secret=consumer_secret,
        query_params=query_params,
        form_params=form_params,
    )
    headers: dict[str, str] = {
        "Authorization": auth_header,
        "Accept": "application/json",
        "User-Agent": safe_ua or DEFAULT_USER_AGENT,
        "Origin": "https://audiomack.com",
        "Referer": "https://audiomack.com/",
    }
    if method.upper() == "POST":
        headers["Content-Type"] = "application/x-www-form-urlencoded"

    http_timeout = httpx.Timeout(connect=10.0, read=18.0, write=10.0, pool=10.0)
    try:
        with httpx.Client(proxy=proxy_url, follow_redirects=False, timeout=http_timeout) as client:
            if method.upper() == "POST":
                resp = client.post(url, params=query_params, data=form_params or {}, headers=headers)
            else:
                resp = client.get(url, params=query_params, headers=headers)
    except httpx.TimeoutException as exc:
        raise AudiomackExtractionError(504, "timeout", "Timed out contacting Audiomack API.") from exc
    except httpx.RequestError as exc:
        raise AudiomackExtractionError(502, "network_error", f"Could not reach Audiomack API: {str(exc)}") from exc

    if resp.status_code == 401:
        # Use 502 so Next.js/clients do not confuse upstream OAuth 401 with SaveVibe X-API-Key 401
        raise AudiomackExtractionError(
            502,
            "unauthorized",
            "Audiomack API rejected the OAuth credentials (401). Please verify AUDIOMACK_CONSUMER_KEY and AUDIOMACK_CONSUMER_SECRET on the backend.",
        )
    if resp.status_code == 403:
        raise AudiomackExtractionError(
            403,
            "forbidden",
            "Audiomack API denied access to this track or server IP (403).",
        )
    if resp.status_code == 404:
        raise AudiomackExtractionError(
            404,
            "not_found",
            "This Audiomack track, album, or playlist was not found, is private, or has been removed.",
        )
    if resp.status_code == 429:
        raise AudiomackExtractionError(
            429,
            "rate_limited",
            "Audiomack API rate limit reached. Please try again shortly.",
        )
    if resp.status_code >= 400:
        raise AudiomackExtractionError(
            502,
            "api_error",
            f"Audiomack API returned HTTP {resp.status_code}.",
        )

    try:
        payload = resp.json()
    except ValueError as exc:
        raise AudiomackExtractionError(
            502,
            "invalid_json",
            "Audiomack API returned a non-JSON response.",
        ) from exc

    if not isinstance(payload, dict):
        raise AudiomackExtractionError(502, "invalid_schema", "Unexpected Audiomack API response format.")
    return payload


def _extract_stream_url_from_payload(payload: Any) -> str:
    if isinstance(payload, str):
        candidate = payload.strip()
        if candidate.startswith(("http://", "https://")) and urlparse(candidate).hostname:
            return candidate
        return ""
    if not isinstance(payload, dict):
        return ""
    for key in ("signedUrl", "signed_url", "streaming_url", "stream_url", "url"):
        val = payload.get(key)
        if isinstance(val, str):
            candidate = val.strip()
            if candidate.startswith(("http://", "https://")) and urlparse(candidate).hostname:
                return candidate
    nested = payload.get("results")
    if isinstance(nested, dict):
        return _extract_stream_url_from_payload(nested)
    return ""


def _guess_audiomack_stream_ext(stream_url: str) -> tuple[str, str]:
    try:
        path = urlparse(stream_url).path.lower()
    except Exception:
        path = ""
    if ".m3u8" in path or "hls" in path:
        return "m3u8", "m3u8_native"
    if ".mp3" in path:
        return "mp3", "https"
    if ".flac" in path:
        return "flac", "https"
    if ".wav" in path:
        return "wav", "https"
    if ".ogg" in path:
        return "ogg", "https"
    if ".opus" in path:
        return "opus", "https"
    if ".aac" in path:
        return "aac", "https"
    if ".m4a" in path or ".mp4" in path:
        return "m4a", "https"
    return "mp3", "https"


def _fetch_audiomack_play_stream(
    track_id: str,
    *,
    proxy_url: Optional[str] = None,
    user_agent: Optional[str] = None,
) -> str:
    safe_id = str(track_id).strip()
    if not _AUDIOMACK_SAFE_ID_RE.match(safe_id):
        raise AudiomackExtractionError(502, "invalid_track_id", "Audiomack returned an invalid track ID.")

    session_id = f"sv_{secrets.token_hex(8)}"
    attempts = (
        ("POST", f"/music/{safe_id}/play", {"session": session_id, "environment": "desktop-web"}),
        ("POST", f"/music/{safe_id}/play", {}),
        ("GET", f"/music/play/{safe_id}", None),
    )
    last_err: Optional[AudiomackExtractionError] = None
    for method, api_path, form_data in attempts:
        try:
            payload = _audiomack_v1_request(
                method,
                api_path,
                form_params=form_data,
                proxy_url=proxy_url,
                user_agent=user_agent,
            )
            stream_url = _extract_stream_url_from_payload(payload)
            if stream_url:
                return stream_url
        except AudiomackExtractionError as exc:
            last_err = exc
            if exc.status_code in (403, 429) or exc.code in ("unauthorized", "missing_credentials"):
                raise
            continue
    if last_err:
        raise last_err
    raise AudiomackExtractionError(422, "no_stream", "Audiomack did not return a playable audio stream for this track.")


def _normalize_audiomack_v1_entry(
    item: dict[str, Any],
    *,
    fallback_url: str,
    proxy_url: Optional[str],
    user_agent: Optional[str],
    ld_meta: Optional[dict[str, Any]] = None,
    parent_album: str = "",
    parent_cover_url: str = "",
) -> Optional[dict[str, Any]]:
    track_id = str(item.get("id") or "").strip()
    stream_url = _extract_stream_url_from_payload(
        {
            "signedUrl": item.get("signedUrl"),
            "signed_url": item.get("signed_url"),
            "streaming_url": item.get("streaming_url"),
            "stream_url": item.get("stream_url"),
        }
    )
    if not stream_url and track_id:
        stream_url = _fetch_audiomack_play_stream(
            track_id,
            proxy_url=proxy_url,
            user_agent=user_agent,
        )
    if not stream_url:
        return None

    uploader = item.get("uploader") if isinstance(item.get("uploader"), dict) else {}
    title = str(item.get("title") or (ld_meta or {}).get("title") or "Audiomack Track").strip()
    artist = str(
        item.get("artist")
        or uploader.get("name")
        or (ld_meta or {}).get("artist")
        or "Unknown Artist"
    ).strip()

    artists_list: list[str] = []
    raw_feat = item.get("featuring") or item.get("featured") or ""
    if isinstance(raw_feat, str) and raw_feat.strip():
        for part in re.split(r"\s*(?:,|&|\band\b|\bx\b)\s*", raw_feat, flags=re.IGNORECASE):
            if part.strip():
                artists_list.append(part.strip())
    elif isinstance(raw_feat, list):
        for entry_feat in raw_feat:
            if isinstance(entry_feat, str) and entry_feat.strip():
                artists_list.append(entry_feat.strip())
            elif isinstance(entry_feat, dict) and str(entry_feat.get("name") or "").strip():
                artists_list.append(str(entry_feat["name"]).strip())

    album = str(
        item.get("album")
        or parent_album
        or (ld_meta or {}).get("album")
        or ""
    ).strip()

    duration_sec = _parse_iso8601_duration(item.get("duration") or (ld_meta or {}).get("duration") or 0)

    thumbnails: list[dict[str, Any]] = []
    for img_key in ("image_base", "image", "artwork"):
        raw_img = item.get(img_key)
        if isinstance(raw_img, str) and raw_img.startswith(("http://", "https://")):
            thumbnails.append({"url": raw_img.strip(), "width": 0, "height": 0, "preference": 2 if img_key == "image_base" else 1})
    if ld_meta and ld_meta.get("cover_url"):
        thumbnails.append({"url": ld_meta["cover_url"], "width": 0, "height": 0, "preference": 0})
    if parent_cover_url:
        thumbnails.append({"url": parent_cover_url, "width": 0, "height": 0, "preference": -1})

    artist_slug = str(uploader.get("url_slug") or item.get("artist_slug") or "").strip()
    track_slug = str(item.get("url_slug") or "").strip()
    webpage_url = fallback_url
    if artist_slug and track_slug and _AUDIOMACK_SAFE_SEG_RE.match(artist_slug) and _AUDIOMACK_SAFE_SEG_RE.match(track_slug):
        webpage_url = f"https://audiomack.com/{artist_slug}/song/{track_slug}"
    elif isinstance(item.get("canonical_url"), str) and item["canonical_url"].startswith("https://audiomack.com/"):
        webpage_url = item["canonical_url"].strip()

    ext, protocol = _guess_audiomack_stream_ext(stream_url)
    bitrate = 0
    try:
        raw_br = item.get("bitrate") or item.get("abr")
        if raw_br:
            bitrate = float(raw_br)
    except (ValueError, TypeError):
        bitrate = 0

    stream_headers = {
        "Referer": "https://audiomack.com/",
        "Origin": "https://audiomack.com",
        "User-Agent": _sanitize_header_value(user_agent) or DEFAULT_USER_AGENT,
    }
    return {
        "id": track_id or hashlib.sha1(webpage_url.encode("utf-8")).hexdigest()[:12],
        "webpage_url": webpage_url,
        "title": title,
        "artist": artist,
        "artists": artists_list,
        "album": album,
        "duration": duration_sec,
        "thumbnails": thumbnails,
        "http_headers": stream_headers,
        "formats": [
            {
                "format_id": f"am_{ext}",
                "url": stream_url,
                "ext": ext,
                "protocol": protocol,
                "vcodec": "none",
                "acodec": "mp3" if ext == "mp3" else ("aac" if ext in ("m4a", "aac") else ext),
                "abr": bitrate or None,
                "http_headers": stream_headers,
            }
        ],
    }


def _extract_audiomack_via_api_v1(
    url_str: str,
    *,
    proxy_url: Optional[str] = None,
    user_agent: Optional[str] = None,
) -> dict[str, Any]:
    parsed = _parse_audiomack_url(url_str)
    if not parsed:
        raise AudiomackExtractionError(
            400,
            "invalid_url",
            "Please enter a valid Audiomack song, album, or playlist URL (e.g. https://audiomack.com/artist/song/track-name).",
        )

    kind = parsed["kind"]
    artist = parsed["artist"]
    slug = parsed["slug"]
    api_path = f"/music/{kind}/{quote(artist, safe='')}/{quote(slug, safe='')}"
    raw_resp = _audiomack_v1_request("GET", api_path, proxy_url=proxy_url, user_agent=user_agent)
    results = raw_resp.get("results") if isinstance(raw_resp.get("results"), dict) else raw_resp

    if kind == "song":
        if not isinstance(results, dict):
            raise AudiomackExtractionError(502, "invalid_schema", "Audiomack API returned an empty song object.")
        ld_meta = {}
        if not (results.get("duration") and (results.get("image_base") or results.get("image"))):
            ld_meta = _fetch_audiomack_ld_json(url_str, proxy_url=proxy_url, user_agent=user_agent)
        entry = _normalize_audiomack_v1_entry(
            results,
            fallback_url=url_str,
            proxy_url=proxy_url,
            user_agent=user_agent,
            ld_meta=ld_meta,
        )
        if not entry:
            raise AudiomackExtractionError(422, "no_stream", "No playable audio stream was found for this Audiomack track.")
        track = _build_audiomack_track_payload(entry, fallback_url=url_str, proxy_url=proxy_url)
        if not track:
            raise AudiomackExtractionError(422, "no_stream", "No downloadable audio stream was found for this Audiomack track.")
        return {
            "isCollection": False,
            "collectionType": "song",
            "collectionTitle": track.get("album") or "",
            "primaryTrack": track,
            "tracks": [track],
        }

    # Album or Playlist
    raw_tracks = results.get("tracks") if isinstance(results, dict) else None
    if not isinstance(raw_tracks, list) or not raw_tracks:
        raise AudiomackExtractionError(404, "not_found", f"No playable tracks were found in this Audiomack {kind}.")

    collection_title = str((results or {}).get("title") or "").strip()[:160]
    parent_cover_url = ""
    for img_key in ("image_base", "image", "artwork"):
        val = (results or {}).get(img_key)
        if isinstance(val, str) and val.startswith(("http://", "https://")):
            parent_cover_url = val.strip()
            break

    tracks: list[dict[str, Any]] = []
    for item in raw_tracks[:15]:
        if not isinstance(item, dict):
            continue
        try:
            entry = _normalize_audiomack_v1_entry(
                item,
                fallback_url=url_str,
                proxy_url=proxy_url,
                user_agent=user_agent,
                parent_album=collection_title,
                parent_cover_url=parent_cover_url,
            )
        except AudiomackExtractionError as exc:
            if exc.code in ("unauthorized", "missing_credentials", "forbidden", "rate_limited"):
                raise
            continue
        if not entry:
            continue
        built = _build_audiomack_track_payload(
            entry,
            fallback_url=str(entry.get("webpage_url") or url_str),
            proxy_url=proxy_url,
            parent_album=collection_title,
            parent_cover_url=parent_cover_url,
        )
        if built:
            tracks.append(built)

    if not tracks:
        raise AudiomackExtractionError(422, "no_stream", f"No downloadable audio streams were found in this Audiomack {kind}.")

    return {
        "isCollection": True,
        "collectionType": kind,
        "collectionTitle": collection_title,
        "primaryTrack": tracks[0],
        "tracks": tracks,
    }


def _extract_audiomack_via_ytdlp(
    url_str: str,
    proxy_url: Optional[str] = None,
    cookies_raw: Optional[str] = None,
    user_agent: Optional[str] = None,
) -> dict[str, Any]:
    safe_ua = _sanitize_header_value(user_agent)
    ydl_opts: dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        "noplaylist": False,
        "playlistend": 15,
        "socket_timeout": 18,
        "retries": 2,
        "extractor_retries": 2,
        "nocheckcertificate": True,
        "geo_bypass": True,
        "writesubtitles": False,
        "writeautomaticsub": False,
        "writethumbnail": False,
        "extract_flat": False,
        "http_headers": {
            "User-Agent": safe_ua or DEFAULT_USER_AGENT,
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": "https://audiomack.com/",
            "Origin": "https://audiomack.com",
        },
    }
    if proxy_url:
        ydl_opts["proxy"] = proxy_url
    if NODE_PATH:
        ydl_opts["js_runtimes"] = {"node": {}}

    temp_cookie_file: Optional[str] = None
    if cookies_raw and cookies_raw.strip():
        temp_cookie_file = _write_temp_cookies_file(cookies_raw, "audiomack")
    if temp_cookie_file:
        ydl_opts["cookiefile"] = temp_cookie_file
    elif ACTIVE_COOKIE_FILE and os.path.exists(ACTIVE_COOKIE_FILE):
        ydl_opts["cookiefile"] = ACTIVE_COOKIE_FILE

    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url_str, download=False)
    finally:
        if temp_cookie_file and os.path.exists(temp_cookie_file):
            try:
                os.remove(temp_cookie_file)
            except OSError:
                pass

    if not info:
        raise ValueError("Could not extract audio information from this Audiomack URL.")

    if isinstance(info.get("entries"), list) and len(info["entries"]) > 0:
        collection_title = str(info.get("title") or info.get("playlist_title") or "").strip()[:160]
        collection_type = "playlist" if "/playlist/" in url_str.lower() else "album"
        first_valid = next((e for e in info["entries"] if isinstance(e, dict)), None)
        parent_cover_url, parent_cover_w, parent_cover_h = _pick_best_audiomack_cover(info, first_valid)
        tracks: list[dict[str, Any]] = []
        for entry in info["entries"]:
            if not isinstance(entry, dict):
                continue
            built = _build_audiomack_track_payload(
                entry,
                fallback_url=url_str,
                proxy_url=proxy_url,
                parent_album=collection_title,
                parent_cover_url=parent_cover_url,
                parent_cover_w=parent_cover_w,
                parent_cover_h=parent_cover_h,
            )
            if built:
                tracks.append(built)
        if not tracks:
            raise ValueError("No playable audio tracks were found in this Audiomack link.")
        return {
            "isCollection": True,
            "collectionType": collection_type,
            "collectionTitle": collection_title,
            "primaryTrack": tracks[0],
            "tracks": tracks,
        }

    track = _build_audiomack_track_payload(
        info,
        fallback_url=url_str,
        proxy_url=proxy_url,
    )
    if not track:
        raise ValueError("No downloadable audio stream was found for this Audiomack track.")
    return {
        "isCollection": False,
        "collectionType": "song",
        "collectionTitle": track.get("album") or "",
        "primaryTrack": track,
        "tracks": [track],
    }


def extract_audiomack_sync(
    url_str: str,
    proxy_url: Optional[str] = None,
    cookies_raw: Optional[str] = None,
    user_agent: Optional[str] = None,
) -> dict[str, Any]:
    consumer_key, consumer_secret = _get_audiomack_oauth_creds()
    has_creds = bool(consumer_key and consumer_secret)

    # 1. Primary path: official api.audiomack.com/v1 with OAuth 1.0a HMAC-SHA1
    if has_creds:
        try:
            return _extract_audiomack_via_api_v1(url_str, proxy_url=proxy_url, user_agent=user_agent)
        except AudiomackExtractionError as exc:
            # Surface explicit auth, permission, missing track, rate limit, or bad URL errors directly
            if exc.status_code in (400, 403, 404, 429) or exc.code == "unauthorized":
                raise
            # Otherwise fall through to yt-dlp as a secondary backup
            print(f"[AUDIOMACK] API v1 fallback to yt-dlp ({exc.code}): {exc.detail}")

    # 2. Fallback path: yt-dlp built-in extractor (legacy endpoint; works if upstream fixes it)
    try:
        return _extract_audiomack_via_ytdlp(
            url_str,
            proxy_url=proxy_url,
            cookies_raw=cookies_raw,
            user_agent=user_agent,
        )
    except yt_dlp.utils.DownloadError as exc:
        msg = str(exc)
        low = msg.lower()
        if "private" in low or "removed" in low or "not found" in low:
            raise AudiomackExtractionError(
                404,
                "not_found",
                "This Audiomack track or album was not found, is private, or has been removed.",
            ) from exc
        if not has_creds and ("failed to parse json" in low or "jsondecodeerror" in low or "<!doctype" in low):
            raise AudiomackExtractionError(
                503,
                "missing_credentials",
                "Audiomack API credentials are not configured on the backend, and yt-dlp's legacy Audiomack endpoint is returning HTML. Please set AUDIOMACK_CONSUMER_KEY and AUDIOMACK_CONSUMER_SECRET in the backend .env.",
            ) from exc
        raise AudiomackExtractionError(
            422,
            "extract_failed",
            "Unable to extract this Audiomack link. Please verify the URL is public and valid.",
        ) from exc


def convert_audiomack_to_mp3_sync(job_id: str, job: dict[str, Any]) -> str:
    if not FFMPEG_PATH:
        raise RuntimeError("FFmpeg is not installed on the backend server.")
    os.makedirs(AUDIOMACK_DIR, exist_ok=True)
    _cleanup_old_audiomack_files()

    safe_job_id = re.sub(r"[^a-zA-Z0-9_-]", "", job_id)
    base_dir = os.path.realpath(AUDIOMACK_DIR)
    out_path = os.path.realpath(os.path.join(base_dir, f"{safe_job_id}.mp3"))
    if not out_path.startswith(base_dir + os.sep):
        raise ValueError("Invalid output path.")
    tmp_path = out_path + ".part.mp3"

    media_url = str(job["media_url"])
    bitrate_kbps = max(64, min(320, int(job.get("bitrate_kbps") or 320)))
    headers = build_upstream_headers(
        media_url,
        custom_headers=job.get("http_headers"),
        explicit_referer="https://audiomack.com/",
    )
    header_blob = "".join(
        f"{k}: {v}\r\n"
        for k, v in headers.items()
        if "\r" not in k and "\n" not in k and ":" not in k and "\r" not in v and "\n" not in v
    )

    cmd = [
        FFMPEG_PATH,
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-headers",
        header_blob,
        "-i",
        media_url,
        "-vn",
        "-c:a",
        "libmp3lame",
        "-b:a",
        f"{bitrate_kbps}k",
        "-ar",
        "44100",
    ]
    if job.get("title"):
        cmd.extend(["-metadata", f"title={str(job['title'])[:180]}"])
    if job.get("artist"):
        cmd.extend(["-metadata", f"artist={str(job['artist'])[:140]}"])
    if job.get("album"):
        cmd.extend(["-metadata", f"album={str(job['album'])[:160]}"])
    cmd.append(tmp_path)

    env = os.environ.copy()
    if job.get("proxy_url"):
        env["http_proxy"] = job["proxy_url"]
        env["https_proxy"] = job["proxy_url"]

    try:
        subprocess.run(cmd, check=True, timeout=180, env=env)
        if not os.path.exists(tmp_path) or os.path.getsize(tmp_path) == 0:
            raise RuntimeError("FFmpeg produced an empty MP3 file.")
        os.replace(tmp_path, out_path)
        return out_path
    except Exception:
        remove_file_quietly(tmp_path)
        raise


@app.post("/api/audiomack", dependencies=[Depends(verify_api_key)])
async def extract_audiomack(request: Request, payload: AudiomackRequest):
    check_backend_rate_limit(request, "audiomack", max_requests=40, window_sec=60)
    url_str = str(payload.url).strip()
    parsed = urlparse(url_str)
    if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname or not is_allowed_audiomack_host(parsed.hostname):
        raise HTTPException(
            status_code=400,
            detail="Please enter a valid Audiomack track, album, or playlist URL (audiomack.com).",
        )

    canon_url = canonicalize_url(url_str)
    cache_key = f"am:{canon_url}"
    if cache_key in audiomack_cache:
        return {"success": True, "cached": True, "data": audiomack_cache[cache_key]}

    lock = audiomack_locks.setdefault(cache_key, asyncio.Lock())
    try:
        async with lock:
            if cache_key in audiomack_cache:
                return {"success": True, "cached": True, "data": audiomack_cache[cache_key]}
            explicit_proxy = (
                validate_safe_proxy_url(payload.proxyUrl)
                if payload.proxyUrl and payload.proxyUrl.strip()
                else None
            )
            data = await asyncio.to_thread(
                extract_audiomack_sync,
                url_str,
                explicit_proxy,
                payload.cookies,
                payload.userAgent,
            )
            audiomack_cache[cache_key] = data
            return {"success": True, "cached": False, "data": data}
    except AudiomackExtractionError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail)
    except yt_dlp.utils.DownloadError as exc:
        msg = str(exc)
        if "private" in msg.lower() or "removed" in msg.lower() or "not found" in msg.lower():
            raise HTTPException(
                status_code=404,
                detail="This Audiomack track or album was not found, is private, or has been removed.",
            )
        raise HTTPException(
            status_code=422,
            detail="Unable to extract this Audiomack link. Please verify the URL is public and valid.",
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Audiomack extraction failed: {str(exc)}")
    finally:
        if not lock.locked() and len(audiomack_locks) > 500:
            audiomack_locks.pop(cache_key, None)


@app.api_route("/api/audiomack-audio", methods=["GET", "HEAD"])
async def serve_audiomack_mp3(
    request: Request,
    token: str = Query(..., min_length=10),
    dl: int = Query(default=1),
):
    check_backend_rate_limit(request, "audiomack_dl", max_requests=60, window_sec=60)
    if not FFMPEG_PATH:
        return make_browser_or_api_error(request, 503, "FFmpeg is not installed on the backend server.", dl)
    try:
        job_id = verify_signed_token(token, audiomack_audio_jobs)
    except HTTPException as exc:
        return make_browser_or_api_error(request, exc.status_code, str(exc.detail), dl)

    job = audiomack_audio_jobs.get(job_id)
    if not job:
        return make_browser_or_api_error(
            request,
            410,
            "Audio download link expired. Please fetch the Audiomack link again.",
            dl,
        )

    lock = audiomack_audio_locks.setdefault(job_id, asyncio.Lock())
    try:
        async with lock:
            ready_path = job.get("ready_path")
            if not (ready_path and os.path.exists(ready_path) and os.path.getsize(ready_path) > 0):
                await asyncio.wait_for(merge_semaphore.acquire(), timeout=120.0)
                try:
                    ready_path = await asyncio.to_thread(convert_audiomack_to_mp3_sync, job_id, job)
                    job["ready_path"] = ready_path
                finally:
                    merge_semaphore.release()
    except asyncio.TimeoutError:
        return make_browser_or_api_error(request, 503, "Server is busy converting audio. Please try again shortly.", dl)
    except Exception as exc:
        return make_browser_or_api_error(request, 502, f"Failed to convert audio to MP3: {str(exc)}", dl)
    finally:
        if not lock.locked() and len(audiomack_audio_locks) > 500:
            audiomack_audio_locks.pop(job_id, None)

    filename = sanitize_filename(
        f"{job.get('artist') or 'Audiomack'} - {job.get('title') or 'Track'}",
        f"{job.get('bitrate_kbps') or 320}kbps",
        "mp3",
    )
    disposition = "attachment" if dl != 0 else "inline"
    return FileResponse(
        path=ready_path,
        media_type="audio/mpeg",
        headers={
            "Content-Disposition": f'{disposition}; filename="{filename}"; filename*=UTF-8\'\'{quote(filename)}',
            "Cache-Control": "private, max-age=300",
            "X-Content-Type-Options": "nosniff",
            "Accept-Ranges": "bytes",
        },
    )

