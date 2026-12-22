# ═══════════════════════════════════════════════════════════════
#                     🎵 SHIZUMUSIC
#
#                   © 2026 BAD MUNDA
#
#                Developed with ❤️ by Bad Munda
#
#             Do not remove or alter the original credits.
#
#           Copyright © 2026 Bad Munda. All rights reserved.
#
#              
# ═══════════════════════════════════════════════════════════════

import asyncio
import logging
import os
import random
import re
import shutil
import sys
from urllib.parse import urlparse, parse_qs
from typing import Optional, Union

import aiofiles
import aiohttp
import yt_dlp
from py_yt import Playlist, VideosSearch
from pyrogram.enums import MessageEntityType
from pyrogram.types import Message
from config import *
from ShizuMusic.utils.formatters import sec_to_iso

logger = logging.getLogger(__name__)

_file_cache: dict[str, str] = {}
_video_cache: dict[str, str] = {}


# ═════════════════════════════════════════════════════════════════════════════
# INTERNAL HELPERS
# ═════════════════════════════════════════════════════════════════════════════

def _extract_video_id(url: str) -> str:
    """Extract raw video ID from any YouTube URL format."""
    if "v=" in url:
        return url.split("v=")[-1].split("&")[0]
    if "youtu.be/" in url:
        return url.split("youtu.be/")[-1].split("?")[0]
    return url


# Public alias — used by the autoplay engine to pull the video id back out
extract_video_id = _extract_video_id


def _cleanup(path: str) -> None:
    try:
        if path and os.path.exists(path):
            os.remove(path)
    except Exception:
        pass


def time_to_seconds(time) -> int:
    """Convert M:SS or H:MM:SS string to total seconds."""
    stringt = str(time)
    return sum(int(x) * 60 ** i for i, x in enumerate(reversed(stringt.split(":"))))


# ═════════════════════════════════════════════════════════════════════════════
# COOKIES  (batbin.me links in COOKIES_URL  +  any *.txt already in cookies/)
# ═════════════════════════════════════════════════════════════════════════════

_ID_RE = re.compile(r"^[A-Za-z0-9_-]{3,64}$")
_cookie_warned = False


def _get_cookie_file() -> Optional[str]:
    """Random cookie file from COOKIES_DIR, or None when there is none."""
    global _cookie_warned
    try:
        files = [
            os.path.join(COOKIES_DIR, f)
            for f in os.listdir(COOKIES_DIR)
            if f.endswith(".txt")
        ]
    except OSError:
        files = []
    if not files:
        if not _cookie_warned:
            _cookie_warned = True
            logger.warning("[cookies] No cookie files found; downloads might fail.")
        return None
    return random.choice(files)


async def save_cookies() -> int:
    """Fetch every COOKIES_URL (batbin.me) into COOKIES_DIR. Returns files saved."""
    if not COOKIES_URL:
        return 0
    os.makedirs(COOKIES_DIR, exist_ok=True)
    saved = 0
    async with aiohttp.ClientSession() as session:
        for url in COOKIES_URL:
            name = url.rstrip("/").split("/")[-1]
            # never use a user-supplied string as a path unless it is plain
            if not re.fullmatch(r"[A-Za-z0-9_-]+", name):
                logger.warning(f"[cookies] Skipping invalid link: {url}")
                continue
            try:
                async with session.get(
                    f"https://batbin.me/raw/{name}",
                    timeout=aiohttp.ClientTimeout(total=60),
                ) as resp:
                    if resp.status != 200:
                        logger.warning(f"[cookies] Failed to fetch {name}: HTTP {resp.status}")
                        continue
                    text = await resp.text()
                if not text.strip():
                    logger.warning(f"[cookies] {name} is empty")
                    continue
                async with aiofiles.open(os.path.join(COOKIES_DIR, f"{name}.txt"), "w") as f:
                    await f.write(text)
                saved += 1
            except Exception as e:
                logger.warning(f"[cookies] Failed to fetch {name}: {e}")
    logger.info(f"[cookies] Saved {saved}/{len(COOKIES_URL)} cookie file(s) in {COOKIES_DIR}/")
    return saved


# ═════════════════════════════════════════════════════════════════════════════
# DOWNLOAD HELPERS  (USE_COOKIES=True  → yt-dlp+cookies first, API fallback)
#                   (USE_COOKIES=False → API first, plain yt-dlp fallback)
# ═════════════════════════════════════════════════════════════════════════════

def _cached(video_id: str, video: bool) -> Optional[str]:
    """Return a completed media file, including formats yt-dlp may choose as fallback."""
    extensions = (
        ("mp4",) if video
        else ("webm", "m4a", "mp3", "opus", "ogg", "aac", "flac", "wav")
    )
    for ext in extensions:
        path = os.path.join(DOWNLOAD_DIR, f"{video_id}.{ext}")
        try:
            if os.path.isfile(path) and os.path.getsize(path) > 0:
                return path
        except OSError:
            continue
    return None


async def _download_via_api(video_id: str, video: bool) -> Optional[str]:
    """Download through the configured API, retrying transient failures."""
    if not (API_URL and API_KEY):
        return None

    path = os.path.join(DOWNLOAD_DIR, f"{video_id}.{'mp4' if video else 'mp3'}")
    tmp = path + ".part"
    endpoint = f"{API_URL.rstrip(chr(47)).removesuffix(chr(47) + 'api')}/download"

    for attempt in range(2):
        _cleanup(tmp)
        started = asyncio.get_running_loop().time()
        try:
            timeout = aiohttp.ClientTimeout(total=180, connect=20, sock_read=45)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(
                    endpoint,
                    params={"url": video_id, "type": "video" if video else "audio"},
                    headers={"x-api-key": API_KEY},
                ) as resp:
                    if resp.status != 200:
                        logger.warning("[api] Download failed: HTTP %s (attempt %s/2)", resp.status, attempt + 1)
                        if resp.status not in (408, 425, 429, 500, 502, 503, 504):
                            return None
                        continue

                    async with aiofiles.open(tmp, "wb") as f:
                        async for chunk in resp.content.iter_chunked(131072):
                            await f.write(chunk)

            size = os.path.getsize(tmp) if os.path.exists(tmp) else 0
            bad = size == 0
            if not bad and size < 4096:
                with open(tmp, "rb") as fh:
                    bad = fh.read(1) in (b"{", b"<", b"[")
            if bad:
                logger.warning("[api] API returned an empty or non-media response")
                _cleanup(tmp)
                return None

            os.replace(tmp, path)
            logger.info(
                "[api] Downloaded %s (%s KB) in %.2fs",
                video_id, size // 1024,
                asyncio.get_running_loop().time() - started,
            )
            return path

        except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as e:
            logger.warning("[api] transient download error for %s (attempt %s/2): %s", video_id, attempt + 1, e)
        except Exception as e:
            logger.error("[api] download error for %s: %s", video_id, e)
            break
        finally:
            if os.path.exists(tmp):
                _cleanup(tmp)

        if attempt == 0:
            await asyncio.sleep(1.5)

    return None


async def _download_ytdlp(video_id: str, video: bool) -> Optional[str]:
    """Download with yt-dlp; retry transient failures and always reap the child process."""
    cmd = [
        sys.executable, "-m", "yt_dlp",
        "--quiet", "--no-warnings", "--no-playlist", "--geo-bypass",
        "--no-overwrites", "--no-check-certificates",
        "--retries", "3", "--fragment-retries", "3", "--extractor-retries", "3",
        "--socket-timeout", "30",
        "-o", os.path.join(DOWNLOAD_DIR, "%(id)s.%(ext)s"),
    ]

    cookie_copy = None
    if USE_COOKIES:
        cookie = _get_cookie_file()
        if cookie:
            cookie_copy = os.path.join(COOKIES_DIR, f".tmp_{video_id}_{os.getpid()}")
            try:
                shutil.copyfile(cookie, cookie_copy)
                cmd += ["--cookies", cookie_copy]
            except OSError as e:
                logger.warning("[cookies] Could not prepare cookie copy: %s", e)
                cookie_copy = None

    if video:
        cmd += [
            "-f", "(bestvideo[height<=?720][width<=?1280][ext=mp4])+(bestaudio)/best[height<=?720]",
            "--merge-output-format", "mp4",
        ]
    else:
        # Allow m4a and other audio formats; _cached() recognizes their extensions.
        cmd += ["-f", "bestaudio/best"]

    cmd += ["--", f"https://www.youtube.com/watch?v={video_id}"]

    try:
        for attempt in range(2):
            proc = None
            try:
                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.PIPE,
                )
                _, err = await asyncio.wait_for(proc.communicate(), timeout=YT_STREAM_TIMEOUT)

                if proc.returncode == 0:
                    found = _cached(video_id, video)
                    if found:
                        logger.info("[yt-dlp] Downloaded %s -> %s", video_id, os.path.basename(found))
                        return found

                    logger.warning("[yt-dlp] exited successfully but no completed media file was found for %s", video_id)
                else:
                    tail = (err or b"").decode(errors="ignore").strip().splitlines()[-1:] or [""]
                    logger.warning(
                        "[yt-dlp] failed for %s (exit %s, attempt %s/2): %s",
                        video_id, proc.returncode, attempt + 1, tail[0],
                    )

            except asyncio.TimeoutError:
                logger.warning("[yt-dlp] timed out for %s (attempt %s/2)", video_id, attempt + 1)
                if proc and proc.returncode is None:
                    proc.kill()
                    try:
                        await asyncio.wait_for(proc.communicate(), timeout=10)
                    except Exception:
                        pass
            except (OSError, asyncio.SubprocessError) as e:
                logger.warning("[yt-dlp] process error for %s (attempt %s/2): %s", video_id, attempt + 1, e)
            except Exception as e:
                logger.error("[yt-dlp] unexpected error for %s: %s", video_id, e)
                break
            finally:
                if proc and proc.returncode is None:
                    try:
                        proc.kill()
                        await proc.wait()
                    except Exception:
                        pass

            # Remove only incomplete yt-dlp artifacts; keep completed media/cache files.
            try:
                for name in os.listdir(DOWNLOAD_DIR):
                    if name.startswith(video_id + ".") and (
                        name.endswith(".part") or name.endswith(".ytdl") or name.endswith(".temp")
                    ):
                        _cleanup(os.path.join(DOWNLOAD_DIR, name))
            except OSError:
                pass

            found = _cached(video_id, video)
            if found:
                return found
            if attempt == 0:
                await asyncio.sleep(2)

        return None
    finally:
        if cookie_copy:
            _cleanup(cookie_copy)


async def _download_impl(link: str, video: bool) -> Optional[str]:
    video_id = _extract_video_id(link)
    if not _ID_RE.fullmatch(video_id or ""):
        logger.warning("[yt] Invalid YouTube video id: %r", video_id)
        return None

    os.makedirs(DOWNLOAD_DIR, exist_ok=True)
    have = _cached(video_id, video)
    if have:
        return have

    # Honor USE_COOKIES as documented: cookie-backed yt-dlp first when enabled;
    # otherwise use the configured API first and yt-dlp as fallback.
    if USE_COOKIES:
        got = await _download_ytdlp(video_id, video)
        if got:
            return got
        if API_URL and API_KEY:
            logger.info("[yt] Cookie/yt-dlp failed; trying API for %s", video_id)
            got = await _download_via_api(video_id, video)
            if got:
                return got
    else:
        if API_URL and API_KEY:
            got = await _download_via_api(video_id, video)
            if got:
                return got
            logger.info("[yt] API failed; trying yt-dlp for %s", video_id)

        got = await _download_ytdlp(video_id, video)
        if got:
            return got

    logger.error("[yt] All configured download methods failed for %s", video_id)
    return None


_download_jobs = {}
_prefetch_slots = asyncio.Semaphore(2)
_prefetch_tasks = set()

async def _download(link: str, video: bool) -> Optional[str]:
    vid = _extract_video_id(link)
    if not _ID_RE.fullmatch(vid or ""):
        return None
    key = (vid, video)
    task = _download_jobs.get(key)
    if task is None:
        task = asyncio.create_task(_download_impl(link, video))
        _download_jobs[key] = task
        task.add_done_callback(lambda t: _download_jobs.pop(key, None) if _download_jobs.get(key) is t else None)
    return await asyncio.shield(task)

async def prefetch_audio(link: str, video: bool = False):
    async with _prefetch_slots:
        return await _download(link, video)

_warm_seen: dict[str, float] = {}
_WARM_AGAIN_AFTER = 1800  # seconds: don't ask the API again for the same song this soon

async def _warm_remote(video_id: str) -> None:
    """Ask the API to cache a queued song (disk + Telegram channel + DB) in the background.

    One short request that returns at once; the song is then ready when its turn
    comes, and play time only reads the cache. The bot never streams the file here.
    """
    if not (API_URL and API_KEY):
        return
    now = asyncio.get_running_loop().time()
    if now - _warm_seen.get(video_id, -_WARM_AGAIN_AFTER) < _WARM_AGAIN_AFTER:
        return
    _warm_seen[video_id] = now
    base = API_URL.rstrip("/")
    if base.endswith("/api"):  # same root as /download; /api is only for the autoplay routes
        base = base[: -len("/api")]
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as session:
            async with session.get(
                f"{base}/warm",
                params={"url": video_id},
                headers={"x-api-key": API_KEY},
            ) as resp:
                if resp.status in (200, 202):
                    logger.info("[warm] %s -> %s", video_id, resp.status)
                else:
                    _warm_seen.pop(video_id, None)  # let a later queue try again
                    logger.warning("[warm] %s failed: HTTP %s", video_id, resp.status)
    except Exception as e:
        _warm_seen.pop(video_id, None)
        logger.warning("[warm] %s: %s", video_id, e)

def _prune_prefetch_cache():
    import time
    from ShizuMusic.core.queue import chat_queues
    active = {_extract_video_id(t.get("url") or "") for q in chat_queues.values() for t in q}
    active.update(k[0] for k in _download_jobs)
    try:
        for name in os.listdir(DOWNLOAD_DIR):
            vid, ext = os.path.splitext(name)
            if not _ID_RE.fullmatch(vid) or ext not in (".mp3", ".webm", ".mp4") or vid in active:
                continue
            path = os.path.join(DOWNLOAD_DIR, name)
            if time.time() - os.path.getmtime(path) > 1800:
                _cleanup(path)
    except OSError:
        pass


def schedule_queue_download(song: dict):
    link = song.get("url") or ""
    video_id = _extract_video_id(link) or ""
    if not _ID_RE.fullmatch(video_id):
        return
    if not song.get("video") and API_URL and API_KEY:
        asyncio.get_running_loop().create_task(_warm_remote(video_id))
        # Also fetch actual bytes to the music bot, not just remote cache.
    if len(_prefetch_tasks) >= 32:
        return
    _prune_prefetch_cache()
    async def run():
        try:
            path = await prefetch_audio(link, bool(song.get("video")))
            if path:

                 # Playback owns cleanup; speculative jobs may be shared by chats.
                logger.info("[queue-prefetch] ready %s", _extract_video_id(link))
        except Exception as e:
            logger.warning("[queue-prefetch] %s", e)
    task = asyncio.get_running_loop().create_task(run())
    _prefetch_tasks.add(task)
    task.add_done_callback(_prefetch_tasks.discard)

async def download_song(link: str) -> Optional[str]:
    """Download audio. Returns local file path or None on failure."""
    return await _download(link, video=False)


async def download_video(link: str) -> Optional[str]:
    """Download video (mp4). Returns local file path or None on failure."""
    return await _download(link, video=True)


# ═════════════════════════════════════════════════════════════════════════════
# PUBLIC — STREAM RESOLVER (backward-compatible)
# ═════════════════════════════════════════════════════════════════════════════

async def resolve_stream(url: str) -> str:
    """Resolve a YouTube URL or video ID to a local audio file path."""
    # Already a local file (e.g. Telegram audio download)
    if os.path.exists(url) and os.path.isfile(url):
        return url

    if url in _file_cache and os.path.exists(_file_cache[url]):
        logger.info("[yt] Cache hit")
        return _file_cache[url]

    downloaded = await download_song(url)
    if downloaded:
        _file_cache[url] = downloaded
        return downloaded

    raise Exception("Download failed (cookies/API). Please try again.")


async def resolve_video_stream(url: str) -> str:
    """Resolve a YouTube URL or video ID to a local MP4 (audio + video) file path."""
    if os.path.exists(url) and os.path.isfile(url):
        return url

    if url in _video_cache and os.path.exists(_video_cache[url]):
        logger.info("[yt] Video cache hit")
        return _video_cache[url]

    downloaded = await download_video(url)
    if downloaded:
        _video_cache[url] = downloaded
        return downloaded

    raise Exception("Video download failed (cookies/API). Please try again.")


# ═════════════════════════════════════════════════════════════════════════════
# PUBLIC — YOUTUBE SEARCH / METADATA
# ═════════════════════════════════════════════════════════════════════════════

def _is_youtube_url(value: str) -> bool:
    """Return True only for supported YouTube video/playlist URLs."""
    try:
        parsed = urlparse(value.strip())
        host = (parsed.hostname or "").lower()
        return host == "youtu.be" or host == "youtube.com" or host.endswith(".youtube.com")
    except Exception:
        return False


def _extract_youtube_metadata(url: str) -> dict:
    """Resolve the exact video URL with yt-dlp without downloading media."""
    options = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        "noplaylist": True,
        "socket_timeout": 25,
        "extractor_retries": 2,
    }
    if USE_COOKIES:
        cookie = _get_cookie_file()
        if cookie:
            options["cookiefile"] = cookie

    with yt_dlp.YoutubeDL(options) as ydl:
        info = ydl.extract_info(url, download=False)

    if not isinstance(info, dict) or not info.get("id"):
        raise Exception("Could not read this YouTube video's details")

    duration = int(info.get("duration") or 0)
    thumb = info.get("thumbnail") or ""
    if not thumb:
        thumbs = info.get("thumbnails") or []
        if thumbs:
            thumb = thumbs[-1].get("url", "")

    return {
        "url": info.get("webpage_url") or f"https://www.youtube.com/watch?v={info['id']}",
        "title": info.get("title") or "Unknown",
        "duration": sec_to_iso(duration),
        "thumbnail": thumb.split("?")[0] if thumb else "",
    }


async def search_yt(query: str):
    """Resolve exact YouTube links; use search only for ordinary text queries."""
    query = (query or "").strip()
    if not query:
        raise Exception("Please provide a song name or YouTube link")

    # A video URL always takes priority over any playlist parameter in the same URL.
    if _is_youtube_url(query):
        parsed = urlparse(query)
        params = parse_qs(parsed.query)
        has_video = bool(params.get("v")) or parsed.netloc.lower().startswith("youtu.be") or "/shorts/" in parsed.path or "/embed/" in parsed.path or "/live/" in parsed.path

        if has_video:
            try:
                info = await asyncio.to_thread(_extract_youtube_metadata, query)
            except Exception as e:
                logger.warning("[youtube] Exact URL metadata failed for %s: %s", query, e)
                raise Exception("This YouTube video could not be opened. Check that the link is valid and publicly available.") from e
            return (info["url"], info["title"], info["duration"], info["thumbnail"])

        # Playlist-only URL: keep the existing playlist parser.
        if params.get("list") or "playlist" in parsed.path:
            pl = await Playlist.get(query)
            vids = pl.get("videos") or []
            if not vids:
                raise Exception("ᴩʟᴀʏʟɪsᴛ ɪs ᴇᴍᴩᴛʏ")
            items = []
            for v in vids:
                raw = v.get("duration", {})
                if isinstance(raw, dict):
                    try:
                        secs = int(raw.get("secondsText", 0))
                    except Exception:
                        secs = 0
                else:
                    try:
                        secs = int(raw or 0)
                    except Exception:
                        secs = 0
                thumbs = v.get("thumbnails") or []
                thumb = thumbs[0].get("url", "").split("?")[0] if thumbs else ""
                items.append({
                    "link": f"https://www.youtube.com/watch?v={v['id']}",
                    "title": v.get("title", "Unknown"),
                    "duration": sec_to_iso(secs),
                    "thumbnail": thumb,
                })
            return {"playlist": items}

        raise Exception("Unsupported YouTube URL. Please send a video or playlist link.")

    # Ordinary text query: search YouTube normally.
    search = VideosSearch(query, limit=1)
    results = await search.next()
    lst = results.get("result", [])
    if not lst:
        raise Exception("ɴᴏ ʀᴇsᴜʟᴛs ғᴏᴜɴᴅ")

    r = lst[0]
    url = r.get("link") or f"https://www.youtube.com/watch?v={r['id']}"
    title = r.get("title", "Unknown")
    thumb = (r.get("thumbnails") or [{}])[0].get("url", "").split("?")[0]
    dur = r.get("duration") or "0:00"
    parts = [int(x) for x in dur.split(":")]
    secs = parts[0] * 3600 + parts[1] * 60 + parts[2] if len(parts) == 3 else parts[0] * 60 + parts[1]
    return (url, title, sec_to_iso(secs), thumb)


# ═════════════════════════════════════════════════════════════════════════════
# "UP NEXT" / RELATED VIDEOS  (used by AutoPlay)
# ═════════════════════════════════════════════════════════════════════════════
_INNERTUBE_NEXT = (
    "https://www.youtube.com/youtubei/v1/next"
    "?prettyPrint=false&key=AIzaSyAO_FJ2SlqU8Q4STEHLGCilw_Y9_11qcW8"
)
_INNERTUBE_CLIENT_VERSION = "2.20250101.00.00"
_DURATION_RE = re.compile(r"^\d{1,2}(?::\d{2}){1,2}$")


def _yt_text(node) -> str:
    """Plain text of a YouTube text object (simpleText / runs / content)."""
    if isinstance(node, str):
        return node
    if isinstance(node, dict):
        if "simpleText" in node:
            return str(node["simpleText"])
        if "runs" in node:
            return "".join(str(r.get("text", "")) for r in node["runs"] if isinstance(r, dict))
        if "content" in node:
            return str(node["content"])
    return ""


def _find_duration(node):
    """First 'm:ss' / 'h:mm:ss' string anywhere inside node."""
    if isinstance(node, str):
        return node if _DURATION_RE.match(node.strip()) else None
    if isinstance(node, dict):
        for v in node.values():
            found = _find_duration(v)
            if found:
                return found.strip()
    elif isinstance(node, list):
        for v in node:
            found = _find_duration(v)
            if found:
                return found.strip()
    return None


def _first_content(node):
    """First 'content' string inside node (used for the channel name)."""
    if isinstance(node, dict):
        if isinstance(node.get("content"), str) and node["content"].strip():
            return node["content"]
        for v in node.values():
            found = _first_content(v)
            if found:
                return found
    elif isinstance(node, list):
        for v in node:
            found = _first_content(v)
            if found:
                return found
    return None


def parse_related(data, exclude_id=None, limit: int = 30):
    """
    Pull the recommended videos out of a youtubei /next response.
    Works with both the old (compactVideoRenderer) and the new
    (lockupViewModel) layouts, so a small YouTube change won't break it.
    """
    out, seen = [], set()

    def add(vid, title, duration, channel):
        if not vid or not title or vid == exclude_id or vid in seen:
            return
        seen.add(vid)
        out.append({"id": vid, "title": title, "duration": duration or "", "channel": channel or ""})

    def walk(node):
        if isinstance(node, dict):
            cvr = node.get("compactVideoRenderer")
            if isinstance(cvr, dict):
                add(
                    cvr.get("videoId"),
                    _yt_text(cvr.get("title")),
                    _yt_text(cvr.get("lengthText")) or _find_duration(cvr.get("thumbnailOverlays")),
                    _yt_text(cvr.get("longBylineText") or cvr.get("shortBylineText")),
                )
            lvm = node.get("lockupViewModel")
            if isinstance(lvm, dict) and lvm.get("contentType") == "LOCKUP_CONTENT_TYPE_VIDEO":
                meta = (lvm.get("metadata") or {}).get("lockupMetadataViewModel") or {}
                add(
                    lvm.get("contentId"),
                    _yt_text(meta.get("title")),
                    _find_duration(lvm.get("contentImage")),
                    _first_content(meta.get("metadata")),
                )
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    walk(data)
    return out[:limit]


async def related_videos(video_id: str, limit: int = 30) -> list:
    """Videos YouTube itself suggests after `video_id` (best source for autoplay)."""
    payload = {
        "context": {
            "client": {
                "clientName": "WEB",
                "clientVersion": _INNERTUBE_CLIENT_VERSION,
                "hl": "en",
                "gl": "US",
            }
        },
        "videoId": video_id,
    }
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
        ),
        "Content-Type": "application/json",
        "Origin": "https://www.youtube.com",
        "X-YouTube-Client-Name": "1",
        "X-YouTube-Client-Version": _INNERTUBE_CLIENT_VERSION,
    }
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                _INNERTUBE_NEXT,
                json=payload,
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=8),
            ) as resp:
                if resp.status != 200:
                    return []
                data = await resp.json(content_type=None)
        return parse_related(data, exclude_id=video_id, limit=limit)
    except Exception as e:
        logger.warning(f"[related_videos] {video_id}: {e}")
        return []


# ═════════════════════════════════════════════════════════════════════════════
# PUBLIC — YouTubeAPI CLASS (full-featured, from Youtube5 style)
# ═════════════════════════════════════════════════════════════════════════════

class YouTubeAPI:
    def __init__(self):
        self.base     = "https://www.youtube.com/watch?v="
        self.regex    = r"(?:youtube\.com|youtu\.be)"
        self.status   = "https://www.youtube.com/oembed?url="
        self.listbase = "https://youtube.com/playlist?list="
        self.reg      = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")

    # ── Helpers ───────────────────────────────────────────────────────────────

    def _build_link(self, link: str, videoid) -> str:
        return (self.base + link) if videoid else link

    def _strip_extra(self, link: str) -> str:
        return link.split("&")[0] if "&" in link else link

    # ── Public methods ────────────────────────────────────────────────────────

    async def exists(self, link: str, videoid: Union[bool, str] = None) -> bool:
        if videoid:
            link = self.base + link
        return bool(re.search(self.regex, link))

    async def url(self, message_1: Message) -> Union[str, None]:
        messages = [message_1]
        if message_1.reply_to_message:
            messages.append(message_1.reply_to_message)
        for message in messages:
            if message.entities:
                for entity in message.entities:
                    if entity.type == MessageEntityType.URL:
                        text = message.text or message.caption
                        return text[entity.offset: entity.offset + entity.length]
            elif message.caption_entities:
                for entity in message.caption_entities:
                    if entity.type == MessageEntityType.TEXT_LINK:
                        return entity.url
        return None

    async def details(self, link: str, videoid: Union[bool, str] = None):
        link = self._strip_extra(self._build_link(link, videoid))
        results = VideosSearch(link, limit=1)
        for result in (await results.next())["result"]:
            title        = result["title"]
            duration_min = result["duration"]
            thumbnail    = result["thumbnails"][0]["url"].split("?")[0]
            vidid        = result["id"]
            duration_sec = int(time_to_seconds(duration_min)) if duration_min else 0
        return title, duration_min, duration_sec, thumbnail, vidid

    async def title(self, link: str, videoid: Union[bool, str] = None) -> str:
        link = self._strip_extra(self._build_link(link, videoid))
        results = VideosSearch(link, limit=1)
        for result in (await results.next())["result"]:
            return result["title"]

    async def duration(self, link: str, videoid: Union[bool, str] = None) -> str:
        link = self._strip_extra(self._build_link(link, videoid))
        results = VideosSearch(link, limit=1)
        for result in (await results.next())["result"]:
            return result["duration"]

    async def thumbnail(self, link: str, videoid: Union[bool, str] = None) -> str:
        link = self._strip_extra(self._build_link(link, videoid))
        results = VideosSearch(link, limit=1)
        for result in (await results.next())["result"]:
            return result["thumbnails"][0]["url"].split("?")[0]

    async def video(self, link: str, videoid: Union[bool, str] = None):
        link = self._strip_extra(self._build_link(link, videoid))
        try:
            downloaded_file = await download_video(link)
            if downloaded_file:
                return 1, downloaded_file
            return 0, "Video download failed"
        except Exception as e:
            return 0, f"Video download error: {e}"

    async def playlist(
        self, link: str, limit: int, user_id, videoid: Union[bool, str] = None
    ) -> list:
        if videoid:
            link = self.listbase + link
        link = self._strip_extra(link)
        try:
            plist = await Playlist.get(link)
        except Exception:
            return []
        videos = plist.get("videos") or []
        ids = []
        for data in videos[:limit]:
            if not data:
                continue
            vid = data.get("id")
            if not vid:
                continue
            ids.append(vid)
        return ids

    async def track(self, link: str, videoid: Union[bool, str] = None):
        link = self._strip_extra(self._build_link(link, videoid))
        results = VideosSearch(link, limit=1)
        for result in (await results.next())["result"]:
            title        = result["title"]
            duration_min = result["duration"]
            vidid        = result["id"]
            yturl        = result["link"]
            thumbnail    = result["thumbnails"][0]["url"].split("?")[0]
        track_details = {
            "title":        title,
            "link":         yturl,
            "vidid":        vidid,
            "duration_min": duration_min,
            "thumb":        thumbnail,
        }
        return track_details, vidid

    async def formats(self, link: str, videoid: Union[bool, str] = None):
        link = self._strip_extra(self._build_link(link, videoid))
        ytdl_opts = {"quiet": True}
        ydl = yt_dlp.YoutubeDL(ytdl_opts)
        with ydl:
            formats_available = []
            r = ydl.extract_info(link, download=False)
            for fmt in r["formats"]:
                try:
                    if "dash" not in str(fmt["format"]).lower():
                        formats_available.append(
                            {
                                "format":      fmt["format"],
                                "filesize":    fmt.get("filesize"),
                                "format_id":   fmt["format_id"],
                                "ext":         fmt["ext"],
                                "format_note": fmt["format_note"],
                                "yturl":       link,
                            }
                        )
                except Exception:
                    continue
        return formats_available, link

    async def slider(
        self, link: str, query_type: int, videoid: Union[bool, str] = None
    ):
        link = self._strip_extra(self._build_link(link, videoid))
        a      = VideosSearch(link, limit=10)
        result = (await a.next()).get("result")
        title        = result[query_type]["title"]
        duration_min = result[query_type]["duration"]
        vidid        = result[query_type]["id"]
        thumbnail    = result[query_type]["thumbnails"][0]["url"].split("?")[0]
        return title, duration_min, thumbnail, vidid

    async def download(
        self,
        link: str,
        mystic,
        video:     Union[bool, str] = None,
        videoid:   Union[bool, str] = None,
        songaudio: Union[bool, str] = None,
        songvideo: Union[bool, str] = None,
        format_id: Union[bool, str] = None,
        title:     Union[bool, str] = None,
    ):
        if videoid:
            link = self.base + link
        try:
            if video:
                downloaded_file = await download_video(link)
            else:
                downloaded_file = await download_song(link)
            if downloaded_file:
                return downloaded_file, True
            return None, False
        except Exception:
            return None, False               
            
