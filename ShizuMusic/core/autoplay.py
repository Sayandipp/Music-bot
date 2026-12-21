"""
SHIZUMUSIC

(c) 2026 BAD MUNDA

Developed with love by Bad Munda

Do not remove or alter the original credits.

Copyright (c) 2026 Bad Munda. All rights reserved.
"""


import asyncio
import logging
import os
import aiohttp
import re
from collections import deque
from typing import Dict, List, Optional

import config

from ShizuMusic.core.queue import add_to_queue, get_queue
from ShizuMusic.utils.db import (
    get_autoplay_lang as _db_get_lang,
    get_autoplay_mood as _db_get_mood,
    is_autoplay_enabled as _db_get_enabled,
    set_autoplay_enabled as _db_set_enabled,
    set_autoplay_lang as _db_set_lang,
    set_autoplay_mood as _db_set_mood,
)
from ShizuMusic.utils.youtube import extract_video_id

logger = logging.getLogger(__name__)
AUTOPLAY_TAG = "🔁 AutoPlay"

AUTOPLAY_BUFFER_SIZE = 5
HISTORY_SIZE = 500
SEARCH_LIMIT = 20
SEARCH_QUERY = "Hindi trending songs"             
FETCH_TIMEOUT = 35  
API_REQUEST_TIMEOUT = 20
API_MAX_RETRIES = 3
API_RETRY_DELAY = 1
API_RETRYABLE = (408, 425, 429, 500, 502, 503, 504)

_enabled: Dict[int, bool] = {}           
_buffer: Dict[int, List[dict]] = {}      
_history: Dict[int, deque] = {}          
_tasks: Dict[int, "asyncio.Task"] = {}  
_locks: Dict[int, asyncio.Lock] = {}   
_seeds = {}
_YT_ID = re.compile(r"^[A-Za-z0-9_-]{11}$")

def is_autoplay(chat_id: int) -> bool:
    mode = _enabled.get(chat_id)
    if mode is not None:
        return mode
    mode = _db_get_enabled(chat_id)
    _enabled[chat_id] = mode
    return mode


def get_autoplay_lang(chat_id: int) -> str:
    return "hindi"


def set_autoplay_lang(chat_id: int, lang: str) -> None:
    # Kept for compatibility with existing bot commands; autoplay stays Hindi-only.
    _db_set_lang(chat_id, "hindi")
    reset_autoplay_state(chat_id)


def get_autoplay_mood(chat_id: int) -> str:
    return "any"


def set_autoplay_mood(chat_id: int, mood: str) -> None:
    # Kept for compatibility; mood does not affect Hindi trending search.
    _db_set_mood(chat_id, "any")
    reset_autoplay_state(chat_id)


def start_autoplay(chat_id: int) -> None:
    _enabled[chat_id] = True
    _db_set_enabled(chat_id, True)
    current = get_queue(chat_id)
    if current:
        schedule_prefetch(chat_id, current[0])


def stop_autoplay(chat_id: int) -> None:
    _enabled[chat_id] = False
    _db_set_enabled(chat_id, False)
    reset_autoplay_state(chat_id)


def reset_autoplay_state(chat_id: int) -> None:
    _seeds.pop(chat_id, None)
    _buffer.pop(chat_id, None)
    task = _tasks.pop(chat_id, None)
    if task and not task.done():
        task.cancel()


def toggle_autoplay(chat_id: int) -> bool:
    enable = not is_autoplay(chat_id)
    if enable:
        start_autoplay(chat_id)
    else:
        stop_autoplay(chat_id)
    return enable


def _seed_id(track: Optional[dict]) -> Optional[str]:
    if not track:
        return None
    vid = track.get("vidid")
    if isinstance(vid, str) and _YT_ID.match(vid):
        return vid
    vid = extract_video_id(track.get("url") or "")
    return vid if isinstance(vid, str) and _YT_ID.match(vid) else None


def _to_seconds(value) -> int:
    if value is None:
        return 0
    if isinstance(value, (int, float)):
        return int(value)
    try:
        return sum(
            int(x) * 60 ** i
            for i, x in enumerate(reversed(str(value).strip().split(":")))
        )
    except Exception:
        return 0


def _fmt_duration(sec: int) -> str:
    sec = int(sec)
    h, rest = divmod(sec, 3600)
    m, s = divmod(rest, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


def _candidate(vid, title, duration, channel="") -> Optional[dict]:
    if not vid or not title:
        return None
    sec = _to_seconds(duration)
    return {
        "id": vid,
        "title": str(title).strip(),
        "duration_sec": sec,
        "duration_min": _fmt_duration(sec) if sec else "0:00",
        "channel": (channel or "").lower(),
    }


def remember(chat_id: int, track: Optional[dict]):
    if not track:
        return
    vid = _seed_id(track)
    title = track.get("title") or ""
    hist = _history.setdefault(chat_id, deque(maxlen=HISTORY_SIZE))
    if hist and hist[-1]["vidid"] == vid and hist[-1]["title"] == title:
        return
    hist.append({"vidid": vid, "title": title})


def _is_dup(chat_id: int, vid: str, title: str, include_buffer: bool = True) -> bool:
    if not vid:
        return True
    if any(h.get("vidid") == vid for h in _history.get(chat_id, ())):
        return True
    if any(_seed_id(t) == vid for t in (get_queue(chat_id) or [])):
        return True
    if include_buffer and any(b.get("id") == vid for b in _buffer.get(chat_id, [])):
        return True
    return False


def _is_hindi_result(track: dict) -> bool:
    """Accept explicit Hindi metadata or Devanagari titles; never trust search rank alone."""
    language = str(
        track.get("language") or track.get("lang") or track.get("defaultAudioLanguage")
        or track.get("audio_language") or ""
    ).strip().lower()
    if language:
        return language in {"hi", "hin", "hindi", "hi-in"}
    title = str(track.get("title") or "")
    # Search results without language metadata are only accepted when the title
    # contains Devanagari text. Romanized Hindi cannot be verified from this API.
    return bool(re.search(r"[\u0900-\u097F]", title))


async def fetch_candidates(chat_id: int, seed: Optional[dict] = None) -> List[dict]:
    base = (os.getenv("AUTOPLAY_URL") or getattr(config, "AUTOPLAY_API_URL", "") or "").strip().rstrip("/")
    key = (os.getenv("AUTOPLAY_KEY") or getattr(config, "AUTOPLAY_API_KEY", "") or "").strip()
    if not base or not key:
        logger.error("[AutoPlay] Set AUTOPLAY_URL and AUTOPLAY_KEY in the deployment environment")
        return []

    # Preserve the configured base URL and use the documented search route.
    if base.endswith("/api"):
        base = base[:-4]
    params = {"q": SEARCH_QUERY, "limit": SEARCH_LIMIT, "api_key": key}
    data = None
    timeout = aiohttp.ClientTimeout(total=API_REQUEST_TIMEOUT)
    async with aiohttp.ClientSession(timeout=timeout) as client:
        for attempt in range(1, API_MAX_RETRIES + 1):
            try:
                async with client.get(f"{base}/search", params=params) as response:
                    if response.status == 200:
                        data = await response.json()
                        break
                    body = (await response.text())[:200]
                    logger.warning("[AutoPlay] API HTTP %s: %s", response.status, body)
                    if response.status not in API_RETRYABLE:
                        return []
            except (asyncio.TimeoutError, aiohttp.ClientError, ValueError) as e:
                logger.warning("[AutoPlay] API request failed: %s", e)
            if attempt < API_MAX_RETRIES:
                await asyncio.sleep(API_RETRY_DELAY)

    if not isinstance(data, dict):
        return []
    tracks = data.get("result") or data.get("tracks") or []
    if not isinstance(tracks, list):
        logger.warning("[AutoPlay] API response has no valid result list")
        return []

    found = []
    for track in tracks:
        if not isinstance(track, dict) or not _is_hindi_result(track):
            continue
        cid = track.get("id") or track.get("video_id")
        title = track.get("title") or ""
        if not isinstance(cid, str) or not _YT_ID.fullmatch(cid) or not title:
            continue
        if _is_dup(chat_id, cid, title):
            continue
        sec = _to_seconds(track.get("duration"))
        max_duration = getattr(config, "MAX_DURATION_SECONDS", 0)
        if sec and max_duration and sec > max_duration:
            continue
        channel = track.get("channel") or track.get("artist") or ""
        if isinstance(channel, dict):
            channel = channel.get("name") or ""
        found.append(_candidate(cid, title, sec, channel))
    logger.info("[AutoPlay] Search returned %s results, %s Hindi candidates", len(tracks), len(found))
    return [c for c in found if c]


async def _fill_buffer(chat_id: int, seed: Optional[dict] = None):
    from ShizuMusic.utils.youtube import schedule_queue_download
    misses = 0
    while is_autoplay(chat_id):
        buf = _buffer.setdefault(chat_id, [])
        if len(buf) >= AUTOPLAY_BUFFER_SIZE:
            return
        try:
            cands = await fetch_candidates(chat_id)
        except Exception as e:
            logger.warning("[AutoPlay] fetch failed: %s", e)
            misses += 1
            if misses >= 3:
                return
            await asyncio.sleep(1)
            continue
        if not is_autoplay(chat_id):
            return
        added = 0
        for c in cands:
            if len(buf) >= AUTOPLAY_BUFFER_SIZE:
                break
            if _is_dup(chat_id, c["id"], c["title"]):
                continue
            buf.append(c)
            added += 1
            try:
                schedule_queue_download({"url": c["id"]})
            except Exception as e:
                logger.debug("[AutoPlay] pre-download scheduling failed: %s", e)
        if added:
            return
        misses += 1
        if misses >= 2:
            return
        await asyncio.sleep(1)


def _start_fill(chat_id: int, seed: dict) -> "asyncio.Task":
    task = _tasks.get(chat_id)
    if task and not task.done():
        return task
    task = asyncio.create_task(_fill_buffer(chat_id, seed))
    _tasks[chat_id] = task

    def _cleanup(t, cid=chat_id):
        if _tasks.get(cid) is t:
            _tasks.pop(cid, None)

    task.add_done_callback(_cleanup)
    return task


def schedule_prefetch(chat_id: int, track: Optional[dict]):
    try:
        if not track or not is_autoplay(chat_id):
            return
        remember(chat_id, track)
        if str(track.get("requester")) != AUTOPLAY_TAG and _seeds.get(chat_id) != _seed_id(track):
            reset_autoplay_state(chat_id)
            _seeds[chat_id] = _seed_id(track)
        if len(_buffer.get(chat_id, [])) >= AUTOPLAY_BUFFER_SIZE:
            return
        _start_fill(chat_id, track)
    except Exception as e:
        logger.warning(f"[AutoPlay] prefetch error: {e}")


def _pop_valid(chat_id: int) -> Optional[dict]:
    buf = _buffer.get(chat_id) or []
    from ShizuMusic.utils.youtube import _cached
    for i, c in enumerate(buf):
        if not _is_dup(chat_id, c["id"], c["title"], include_buffer=False) and _cached(c["id"], False):
            return buf.pop(i)
    while buf:
        c = buf.pop(0)
        if not _is_dup(chat_id, c["id"], c["title"], include_buffer=False):
            return c
    return None


async def autoplay_next(chat_id: int, last_track: Optional[dict]) -> bool:
    try:
        if not last_track or not is_autoplay(chat_id):
            return False
        lock = _locks.setdefault(chat_id, asyncio.Lock())
        async with lock:
            remember(chat_id, last_track)
            # A manually queued item must always play before autoplay.
            if get_queue(chat_id):
                return True
            item = _pop_valid(chat_id)
            if not item:
                task = _start_fill(chat_id, last_track)
                deadline = asyncio.get_running_loop().time() + FETCH_TIMEOUT
                while (not _buffer.get(chat_id) and not task.done()
                       and asyncio.get_running_loop().time() < deadline):
                    await asyncio.sleep(0.2)
                if get_queue(chat_id):
                    return True
                item = _pop_valid(chat_id)
            if not item or not is_autoplay(chat_id):
                return False
            add_to_queue(chat_id, {
                "url": f"https://www.youtube.com/watch?v={item['id']}",
                "title": item["title"],
                "duration": item["duration_min"],
                "duration_seconds": item["duration_sec"],
                "requester": AUTOPLAY_TAG,
                "requester_id": last_track.get("requester_id") or 0,
                "thumbnail": f"https://i.ytimg.com/vi/{item['id']}/hqdefault.jpg",
                "vidid": item["id"],
            })
            remember(chat_id, {"vidid": item["id"], "title": item["title"]})
            _start_fill(chat_id, last_track)
            return True
    except Exception as e:
        logger.warning(f"[AutoPlay] autoplay_next failed: {e}")
        return False


AUTOPLAY_LANGS = "auto hindi english punjabi brazilian russian korean japanese spanish arabic turkish tamil telugu bengali marathi gujarati bhojpuri haryanvi urdu french chinese".split()
AUTOPLAY_MOODS = "any romantic sad happy party chill workout bhajan retro rap acoustic funk phonk".split()
