import asyncio
from collections import deque
from contextlib import asynccontextmanager
import ipaddress
import os
import re
import socket
import time
from typing import Any
from urllib.parse import unquote, urljoin, urlsplit

from fastapi import FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
import httpx
from starlette.exceptions import HTTPException as StarletteHTTPException

API_NAME = "Creater Work YT API V1"

MAX_URL_LENGTH = 2048
MAX_REDIRECTS = 5
MAX_JSON_BYTES = 1_048_576  # 1 MB limit for remote JSON metadata responses

RATE_LIMIT_REQUESTS = int(os.getenv("RATE_LIMIT_REQUESTS", "30"))
RATE_LIMIT_WINDOW_SECONDS = int(os.getenv("RATE_LIMIT_WINDOW_SECONDS", "60"))
MAX_TRACKED_CLIENTS = 5000

REQUEST_TIMEOUT = httpx.Timeout(connect=5.0, read=8.0, write=5.0, pool=5.0)
DEFAULT_HEADERS = {
    "User-Agent": "CreaterWorkYTAPI/1.0 (+https://creater-work-yt-api-v1.vercel.app)",
    "Accept": "application/json, video/*;q=0.9, */*;q=0.1",
}

BLOCKED_HOSTNAMES = {
    "localhost",
    "localhost.localdomain",
    "ip6-localhost",
    "ip6-loopback",
    "metadata.google.internal",
    "metadata",
}
BLOCKED_HOST_SUFFIXES = (".localhost", ".local", ".internal", ".arpa")

YOUTUBE_HOSTS = {
    "youtube.com",
    "www.youtube.com",
    "m.youtube.com",
    "music.youtube.com",
    "youtu.be",
    "www.youtu.be",
    "youtube-nocookie.com",
    "www.youtube-nocookie.com",
}
YOUTUBE_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{11}$")
ISO8601_DURATION_PATTERN = re.compile(
    r"^P(?:(?P<days>\d+)D)?T?(?:(?P<hours>\d+)H)?(?:(?P<minutes>\d+)M)?(?:(?P<seconds>\d+)S)?$"
)

VIMEO_HOSTS = {"vimeo.com", "www.vimeo.com", "player.vimeo.com"}
VIMEO_ID_PATTERN = re.compile(r"/(?:video/|channels/[^/]+/)?(\d+)(?:$|[/?#])")

DIRECT_VIDEO_EXTENSIONS = (
    ".mp4",
    ".m4v",
    ".webm",
    ".mov",
    ".ogv",
    ".mkv",
    ".avi",
    ".mpeg",
    ".mpg",
    ".3gp",
)
UNSUPPORTED_STREAM_MIME_TYPES = {
    "application/vnd.apple.mpegurl",
    "application/x-mpegurl",
    "audio/mpegurl",
    "application/dash+xml",
}
ALLOWED_DIRECT_MIME_TYPES = {
    "application/mp4",
    "application/ogg",
}


class APIError(Exception):
    def __init__(self, status_code: int, error: str, message: str) -> None:
        self.status_code = status_code
        self.error = error
        self.message = message
        super().__init__(message)


class InMemoryRateLimiter:
    """Sliding-window rate limiter per client IP (per serverless instance)."""

    def __init__(self, max_requests: int, window_seconds: int) -> None:
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self._hits: dict[str, deque[float]] = {}
        self._lock = asyncio.Lock()

    async def check(self, client_key: str) -> tuple[bool, int]:
        now = time.monotonic()
        cutoff = now - self.window_seconds

        async with self._lock:
            if len(self._hits) >= MAX_TRACKED_CLIENTS and client_key not in self._hits:
                stale_keys = [
                    key
                    for key, stamps in self._hits.items()
                    if not stamps or stamps[-1] <= cutoff
                ]
                for key in stale_keys:
                    del self._hits[key]
                if len(self._hits) >= MAX_TRACKED_CLIENTS:
                    oldest_key = next(iter(self._hits))
                    del self._hits[oldest_key]

            timestamps = self._hits.setdefault(client_key, deque())
            while timestamps and timestamps[0] <= cutoff:
                timestamps.popleft()

            if len(timestamps) >= self.max_requests:
                retry_after = max(1, int(self.window_seconds - (now - timestamps[0])) + 1)
                return False, retry_after

            timestamps.append(now)
            return True, 0


rate_limiter = InMemoryRateLimiter(RATE_LIMIT_REQUESTS, RATE_LIMIT_WINDOW_SECONDS)


@asynccontextmanager
async def lifespan(application: FastAPI):
    application.state.http = httpx.AsyncClient(
        timeout=REQUEST_TIMEOUT,
        follow_redirects=False,
        headers=DEFAULT_HEADERS,
    )
    try:
        yield
    finally:
        await application.state.http.aclose()


app = FastAPI(
    title=API_NAME,
    version="1.0.0",
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
    lifespan=lifespan,
)


@app.middleware("http")
async def security_headers_middleware(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Cache-Control"] = "no-store"
    return response


@app.exception_handler(APIError)
async def api_error_handler(_: Request, exc: APIError) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "success": False,
            "api": API_NAME,
            "error": exc.error,
            "message": exc.message,
        },
    )


@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(_: Request, exc: StarletteHTTPException) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "success": False,
            "api": API_NAME,
            "error": "http_error",
            "message": str(exc.detail) if exc.detail else "Request failed.",
        },
    )


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(_: Request, __: RequestValidationError) -> JSONResponse:
    return JSONResponse(
        status_code=400,
        content={
            "success": False,
            "api": API_NAME,
            "error": "invalid_request",
            "message": "Invalid request parameters.",
        },
    )


@app.exception_handler(Exception)
async def unhandled_exception_handler(_: Request, __: Exception) -> JSONResponse:
    return JSONResponse(
        status_code=500,
        content={
            "success": False,
            "api": API_NAME,
            "error": "server_error",
            "message": "An unexpected internal server error occurred.",
        },
    )


def get_client_ip(request: Request) -> str:
    real_ip = request.headers.get("x-real-ip")
    if real_ip:
        return real_ip.strip()
    forwarded_for = request.headers.get("x-forwarded-for")
    if forwarded_for:
        return forwarded_for.split(",")[0].strip()
    if request.client and request.client.host:
        return request.client.host
    return "unknown"


def is_public_ip(ip_str: str) -> bool:
    try:
        ip_obj = ipaddress.ip_address(ip_str)
    except ValueError:
        return False

    if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
        ip_obj = ip_obj.ipv4_mapped

    if (
        not ip_obj.is_global
        or ip_obj.is_private
        or ip_obj.is_loopback
        or ip_obj.is_link_local
        or ip_obj.is_multicast
        or ip_obj.is_reserved
        or ip_obj.is_unspecified
    ):
        return False

    if isinstance(ip_obj, ipaddress.IPv4Address):
        cgnat = ipaddress.ip_network("100.64.0.0/10")
        if ip_obj in cgnat:
            return False

    return True


def validate_url_syntax(raw_url: str) -> tuple[str, str, int]:
    cleaned = raw_url.strip()
    if not cleaned:
        raise APIError(400, "missing_url", "The 'url' query parameter is required.")

    if len(cleaned) > MAX_URL_LENGTH:
        raise APIError(400, "invalid_url", "URL exceeds maximum allowed length.")

    if any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in cleaned):
        raise APIError(400, "invalid_url", "URL contains invalid whitespace or control characters.")

    try:
        parsed = urlsplit(cleaned)
    except ValueError:
        raise APIError(400, "invalid_url", "Malformed URL.")

    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        raise APIError(400, "invalid_url", "Only http and https URLs are supported.")

    if parsed.username is not None or parsed.password is not None:
        raise APIError(400, "invalid_url", "Embedded credentials in URLs are not permitted.")

    hostname = (parsed.hostname or "").strip(".").lower()
    if not hostname:
        raise APIError(400, "invalid_url", "URL must contain a valid hostname.")

    if hostname in BLOCKED_HOSTNAMES or hostname.endswith(BLOCKED_HOST_SUFFIXES):
        raise APIError(403, "forbidden_target", "Access to local or internal hosts is not allowed.")

    try:
        port = parsed.port or (443 if scheme == "https" else 80)
    except ValueError:
        raise APIError(400, "invalid_url", "URL contains an invalid port.")

    if port < 1 or port > 65535:
        raise APIError(400, "invalid_url", "URL port is out of valid range.")

    return cleaned, hostname, port


async def ensure_safe_host(hostname: str, port: int) -> None:
    try:
        ip_literal = ipaddress.ip_address(hostname)
    except ValueError:
        ip_literal = None

    if ip_literal is not None:
        if not is_public_ip(str(ip_literal)):
            raise APIError(403, "forbidden_target", "Private or non-public IP addresses are blocked.")
        return

    try:
        addr_info = await asyncio.to_thread(
            socket.getaddrinfo,
            hostname,
            port,
            socket.AF_UNSPEC,
            socket.SOCK_STREAM,
        )
    except socket.gaierror:
        raise APIError(404, "unavailable_video", "Unable to resolve source hostname.")

    resolved_ips = {info[4][0] for info in addr_info if info[4]}
    if not resolved_ips:
        raise APIError(404, "unavailable_video", "Unable to resolve source hostname.")

    for ip in resolved_ips:
        if not is_public_ip(ip):
            raise APIError(
                403,
                "forbidden_target",
                "Source resolves to a private, loopback, or restricted IP address.",
            )


async def safe_probe_url(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    headers: dict[str, str] | None = None,
) -> tuple[httpx.Response, str]:
    """Perform an SSRF-safe HTTP request without buffering large media bodies."""
    current_url = url
    current_method = method

    for _ in range(MAX_REDIRECTS + 1):
        current_url, hostname, port = validate_url_syntax(current_url)
        await ensure_safe_host(hostname, port)

        try:
            async with client.stream(current_method, current_url, headers=headers) as resp:
                if resp.status_code in (301, 302, 303, 307, 308):
                    location = resp.headers.get("location")
                    if not location:
                        raise APIError(502, "upstream_error", "Redirect response missing Location header.")
                    current_url = urljoin(current_url, location)
                    if resp.status_code == 303:
                        current_method = "GET"
                    continue

                # Copy headers/status without reading body for media probes
                probe_response = httpx.Response(
                    status_code=resp.status_code,
                    headers=resp.headers,
                    request=resp.request,
                )
                return probe_response, current_url
        except httpx.TimeoutException:
            raise APIError(504, "request_timeout", "Timed out waiting for source response.")
        except httpx.RequestError:
            raise APIError(502, "upstream_error", "Failed to connect to the video source.")

    raise APIError(502, "upstream_error", "Too many redirects returned by the source.")


async def safe_fetch_json(
    client: httpx.AsyncClient,
    url: str,
) -> tuple[int, dict[str, Any]]:
    """Safely fetch bounded JSON metadata from an authorized upstream endpoint."""
    current_url = url

    for _ in range(MAX_REDIRECTS + 1):
        current_url, hostname, port = validate_url_syntax(current_url)
        await ensure_safe_host(hostname, port)

        try:
            async with client.stream("GET", current_url) as resp:
                if resp.status_code in (301, 302, 303, 307, 308):
                    location = resp.headers.get("location")
                    if not location:
                        raise APIError(502, "upstream_error", "Redirect response missing Location header.")
                    current_url = urljoin(current_url, location)
                    continue

                chunks = []
                total_bytes = 0
                async for chunk in resp.aiter_bytes():
                    total_bytes += len(chunk)
                    if total_bytes > MAX_JSON_BYTES:
                        raise APIError(502, "upstream_error", "Upstream metadata response exceeded size limit.")
                    chunks.append(chunk)

                if resp.status_code >= 400:
                    return resp.status_code, {}

                raw_body = b"".join(chunks)
                try:
                    data = httpx.Response(200, content=raw_body).json()
                except ValueError:
                    raise APIError(502, "upstream_error", "Invalid JSON received from upstream source.")

                if not isinstance(data, dict):
                    raise APIError(502, "upstream_error", "Unexpected metadata format from upstream source.")

                return resp.status_code, data
        except httpx.TimeoutException:
            raise APIError(504, "request_timeout", "Timed out waiting for upstream metadata.")
        except httpx.RequestError:
            raise APIError(502, "upstream_error", "Failed to connect to upstream metadata service.")

    raise APIError(502, "upstream_error", "Too many redirects from upstream metadata service.")


def extract_youtube_video_id(parsed_url) -> str | None:
    host = (parsed_url.hostname or "").lower()
    path_parts = [p for p in parsed_url.path.split("/") if p]
    candidate: str | None = None

    if host in ("youtu.be", "www.youtu.be"):
        candidate = path_parts[0] if path_parts else None
    elif parsed_url.path == "/watch":
        query_pairs = dict(
            pair.split("=", 1) for pair in parsed_url.query.split("&") if "=" in pair
        )
        candidate = unquote(query_pairs["v"]) if "v" in query_pairs else None
    elif len(path_parts) >= 2 and path_parts[0] in ("shorts", "embed", "live", "v"):
        candidate = path_parts[1]

    if candidate and YOUTUBE_ID_PATTERN.fullmatch(candidate):
        return candidate
    return None


def parse_iso8601_duration(value: str | None) -> int | None:
    if not value:
        return None
    match = ISO8601_DURATION_PATTERN.fullmatch(value.strip())
    if not match:
        return None
    days = int(match.group("days") or 0)
    hours = int(match.group("hours") or 0)
    minutes = int(match.group("minutes") or 0)
    seconds = int(match.group("seconds") or 0)
    return days * 86400 + hours * 3600 + minutes * 60 + seconds


async def handle_youtube(client: httpx.AsyncClient, parsed_url) -> dict[str, Any]:
    video_id = extract_youtube_video_id(parsed_url)
    if not video_id:
        raise APIError(422, "unsupported_source", "URL does not reference a valid YouTube video.")

    api_key = os.getenv("YOUTUBE_API_KEY", "").strip()
    if api_key:
        yt_api_url = (
            "https://www.googleapis.com/youtube/v3/videos"
            f"?part=snippet,contentDetails,status&id={video_id}&key={api_key}"
        )
        status_code, data = await safe_fetch_json(client, yt_api_url)
        if status_code == 200:
            items = data.get("items") or []
            if not items:
                raise APIError(404, "unavailable_video", "YouTube video not found or unavailable.")

            item = items[0]
            status_info = item.get("status") or {}
            if status_info.get("privacyStatus") == "private":
                raise APIError(403, "private_video", "This YouTube video is private.")

            snippet = item.get("snippet") or {}
            content_details = item.get("contentDetails") or {}
            thumbnails = snippet.get("thumbnails") or {}
            thumbnail_url = None
            for key in ("maxres", "standard", "high", "medium", "default"):
                if key in thumbnails and thumbnails[key].get("url"):
                    thumbnail_url = thumbnails[key]["url"]
                    break

            duration_seconds = parse_iso8601_duration(content_details.get("duration"))
            return {
                "success": True,
                "api": API_NAME,
                "title": snippet.get("title"),
                "thumbnail": thumbnail_url,
                "duration": duration_seconds,
                "download": None,
                "message": (
                    "Metadata retrieved via YouTube Data API v3. Direct downloads are not "
                    "offered for YouTube URLs unless authorized through official YouTube or "
                    "rights-holder channels."
                ),
            }

    oembed_url = (
        f"https://www.youtube.com/oembed?url=https://www.youtube.com/watch?v={video_id}&format=json"
    )
    status_code, data = await safe_fetch_json(client, oembed_url)

    if status_code in (401, 403):
        raise APIError(
            403,
            "private_video",
            "Video is private or restricted by the rights holder.",
        )
    if status_code == 404:
        raise APIError(404, "unavailable_video", "YouTube video not found or unavailable.")
    if status_code != 200:
        raise APIError(502, "upstream_error", "Failed to retrieve YouTube video metadata.")

    return {
        "success": True,
        "api": API_NAME,
        "title": data.get("title"),
        "thumbnail": data.get("thumbnail_url"),
        "duration": None,
        "download": None,
        "message": (
            "Metadata retrieved via official YouTube oEmbed. Download availability depends on "
            "official YouTube and rights-holder permissions."
        ),
    }


async def handle_vimeo(client: httpx.AsyncClient, parsed_url) -> dict[str, Any]:
    match = VIMEO_ID_PATTERN.search(parsed_url.path)
    if not match:
        raise APIError(422, "unsupported_source", "URL does not reference a valid Vimeo video.")

    video_id = match.group(1)
    oembed_url = f"https://vimeo.com/api/oembed.json?url=https://vimeo.com/{video_id}"
    status_code, data = await safe_fetch_json(client, oembed_url)

    if status_code in (401, 403):
        raise APIError(403, "private_video", "This Vimeo video is private or password-protected.")
    if status_code == 404:
        raise APIError(404, "unavailable_video", "Vimeo video not found or unavailable.")
    if status_code != 200:
        raise APIError(502, "upstream_error", "Failed to retrieve Vimeo video metadata.")

    duration = data.get("duration")
    return {
        "success": True,
        "api": API_NAME,
        "title": data.get("title"),
        "thumbnail": data.get("thumbnail_url"),
        "duration": int(duration) if isinstance(duration, (int, float)) else None,
        "download": None,
        "message": (
            "Metadata retrieved via official Vimeo oEmbed. Download availability depends on "
            "source permissions."
        ),
    }


def extract_filename(content_disposition: str | None, url: str) -> str:
    if content_disposition:
        utf8_match = re.search(r"filename\*\s*=\s*UTF-8''([^;]+)", content_disposition, re.IGNORECASE)
        if utf8_match:
            candidate = os.path.basename(unquote(utf8_match.group(1).strip().strip('"')))
            if candidate:
                return candidate
        plain_match = re.search(r'filename\s*=\s*"?([^";]+)"?', content_disposition, re.IGNORECASE)
        if plain_match:
            candidate = os.path.basename(plain_match.group(1).strip())
            if candidate:
                return candidate

    path_name = os.path.basename(unquote(urlsplit(url).path))
    return path_name or "video"


def parse_content_length(headers: httpx.Headers, status_code: int) -> int | None:
    if status_code == 206:
        content_range = headers.get("content-range", "")
        if "/" in content_range:
            total = content_range.rsplit("/", 1)[-1].strip()
            if total.isdigit():
                return int(total)
    raw_len = headers.get("content-length")
    if raw_len and raw_len.isdigit():
        return int(raw_len)
    return None


async def handle_direct_media(client: httpx.AsyncClient, url: str) -> dict[str, Any]:
    resp, final_url = await safe_probe_url(client, "HEAD", url)

    if resp.status_code in (405, 501):
        resp, final_url = await safe_probe_url(
            client,
            "GET",
            final_url,
            headers={"Range": "bytes=0-0"},
        )

    if resp.status_code == 401:
        raise APIError(
            403,
            "private_video",
            "Source requires authentication; video is private or download is not permitted.",
        )
    if resp.status_code == 403:
        raise APIError(
            403,
            "download_not_permitted",
            "Access denied by source; download is not permitted.",
        )
    if resp.status_code in (404, 410):
        raise APIError(404, "unavailable_video", "Video resource not found or unavailable.")
    if resp.status_code >= 400:
        raise APIError(502, "upstream_error", f"Source returned HTTP {resp.status_code}.")

    content_type = resp.headers.get("content-type", "").split(";", 1)[0].strip().lower()
    if content_type in UNSUPPORTED_STREAM_MIME_TYPES:
        raise APIError(
            422,
            "unsupported_source",
            "Segmented or DRM-protected streaming manifests are not supported for direct download.",
        )

    lower_path = urlsplit(final_url).path.lower()
    is_direct_video = (
        content_type.startswith("video/")
        or content_type in ALLOWED_DIRECT_MIME_TYPES
        or (
            content_type == "application/octet-stream"
            and lower_path.endswith(DIRECT_VIDEO_EXTENSIONS)
        )
    )

    if not is_direct_video:
        raise APIError(
            422,
            "unsupported_source",
            "URL does not point to a supported video platform or direct video file.",
        )

    filename = extract_filename(resp.headers.get("content-disposition"), final_url)
    content_length = parse_content_length(resp.headers, resp.status_code)
    accept_ranges = (
        resp.status_code == 206
        or resp.headers.get("accept-ranges", "").strip().lower() == "bytes"
    )

    raw_duration = resp.headers.get("x-content-duration")
    duration: int | None = None
    if raw_duration:
        try:
            duration = int(float(raw_duration))
        except ValueError:
            duration = None

    return {
        "success": True,
        "api": API_NAME,
        "title": filename,
        "thumbnail": None,
        "duration": duration,
        "download": {
            "permitted": True,
            "method": "direct",
            "url": final_url,
            "filename": filename,
            "content_type": content_type,
            "content_length": content_length,
            "accept_ranges": accept_ranges,
        },
        "message": "Direct media download is permitted by the source.",
    }


@app.get("/")
async def root() -> dict[str, Any]:
    return {
        "success": True,
        "api": API_NAME,
        "status": "running",
        "endpoints": {
            "analyze_url": "/api/url?url=VIDEO_URL",
            "health": "/health",
        },
    }


@app.get("/health")
async def health() -> dict[str, Any]:
    return {
        "success": True,
        "api": API_NAME,
        "status": "ok",
    }


@app.get("/api/url")
async def analyze_video_url(
    request: Request,
    url: str | None = Query(default=None, description="Public video URL to inspect"),
) -> JSONResponse:
    client_ip = get_client_ip(request)
    allowed, retry_after = await rate_limiter.check(client_ip)
    if not allowed:
        return JSONResponse(
            status_code=429,
            headers={"Retry-After": str(retry_after)},
            content={
                "success": False,
                "api": API_NAME,
                "error": "rate_limit_exceeded",
                "message": f"Rate limit exceeded. Retry after {retry_after} seconds.",
            },
        )

    if url is None:
        raise APIError(400, "missing_url", "The 'url' query parameter is required.")

    validated_url, hostname, port = validate_url_syntax(url)
    parsed = urlsplit(validated_url)
    client: httpx.AsyncClient = request.app.state.http

    if hostname in YOUTUBE_HOSTS:
        payload = await handle_youtube(client, parsed)
    elif hostname in VIMEO_HOSTS:
        payload = await handle_vimeo(client, parsed)
    else:
        await ensure_safe_host(hostname, port)
        payload = await handle_direct_media(client, validated_url)

    return JSONResponse(status_code=200, content=payload)
