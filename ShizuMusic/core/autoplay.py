"""
SHIZUMUSIC

(c) 2026 BAD MUNDA

Developed with love by Bad Munda

Do not remove or alter the original credits.

Copyright (c) 2026 Bad Munda. All rights reserved.
"""

import asyncio
import logging
import re
from collections import deque
from typing import Dict, List, Optional
from urllib.parse import urlparse

import aiohttp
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
HISTORY_SIZE = 80
FETCH_TIMEOUT = 35
API_REQUEST_TIMEOUT = 20
API_MAX_RETRIES = 3
API_RETRY_DELAY = 1
API_RETRYABLE = (408, 425, 429, 500, 502, 503, 504)
SEARCH_LIMIT = 20

_enabled: Dict[int, bool] = {}
_buffer: Dict[int, List[dict]] = {}
_history: Dict[int, deque] = {}
_tasks: Dict[int, "asyncio.Task"] = {}
_locks: Dict[int, asyncio.Lock] = {}
_seeds: Dict[int, Optional[str]] = {}

_YT_ID = re.compile(r"^[A-Za-z0-9_-]{11}$")


def is_autoplay(chat_id: int) -> bool:
    mode = _enabled.get(chat_id)
    if mode is not None:
        return mode
    mode = _db_get_enabled(chat_id)
    _enabled[chat_id] = mode
    return mode


def get_autoplay_lang(chat_id: int) -> str:
    # Hindi is the default when no language is saved (or legacy "auto" is saved).
    saved = _db_get_lang(chat_id)
    if not saved or str(saved).strip().lower() == "auto":
        return "hindi"
    return str(saved).strip().lower()


def set_autoplay_lang(chat_id: int, lang: str) -> None:
    _db_set_lang(chat_id, lang)
    reset_autoplay_state(chat_id)


def get_autoplay_mood(chat_id: int) -> str:
    return _db_get_mood(chat_id) or "any"


def set_autoplay_mood(chat_id: int, mood: str) -> None:
    _db_set_mood(chat_id, mood)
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
    if not isinstance(track, dict):
        return None

    vid = track.get("vidid") or track.get("video_id") or track.get("id")
    if isinstance(vid, str) and _YT_ID.fullmatch(vid):
        return vid

    url = track.get("url") or track.get("link") or ""
    try:
        vid = extract_video_id(url)
    except Exception:
        vid = None
    return vid if isinstance(vid, str) and _YT_ID.fullmatch(vid) else None


def _to_seconds(value) -> int:
    if value is None:
        return 0
    if isinstance(value, (int, float)):
        return max(0, int(value))

    try:
        parts = [int(x) for x in str(value).strip().split(":")]
        if not parts or any(x < 0 for x in parts):
            return 0
        total = 0
        for part in parts:
            total = total * 60 + part
        return total
    except (TypeError, ValueError):
        return 0


def _fmt_duration(sec: int) -> str:
    sec = max(0, int(sec))
    hours, rest = divmod(sec, 3600)
    minutes, seconds = divmod(rest, 60)
    return f"{hours}:{minutes:02d}:{seconds:02d}" if hours else f"{minutes}:{seconds:02d}"


def _candidate(vid, title, duration, channel="") -> Optional[dict]:
    if not isinstance(vid, str) or not _YT_ID.fullmatch(vid) or not title:
        return None

    sec = _to_seconds(duration)
    if isinstance(channel, dict):
        channel = channel.get("name") or ""
    return {
        "id": vid,
        "title": str(title).strip(),
        "duration_sec": sec,
        "duration_min": _fmt_duration(sec) if sec else "0:00",
        "channel": str(channel or "").strip().lower(),
    }


def remember(chat_id: int, track: Optional[dict]) -> None:
    if not isinstance(track, dict):
        return

    vid = _seed_id(track)
    title = str(track.get("title") or "").strip()
    if not vid and not title:
        return

    hist = _history.setdefault(chat_id, deque(maxlen=HISTORY_SIZE))
    if hist and hist[-1]["vidid"] == vid and hist[-1]["title"] == title:
        return
    hist.append({"vidid": vid, "title": title})


def _is_dup(chat_id: int, vid: str, title: str = "") -> bool:
    if not vid:
        return True

    if any(h.get("vidid") == vid for h in _history.get(chat_id, ())):
        return True

    for queued in get_queue(chat_id) or []:
        if _seed_id(queued) == vid:
            return True
    return False


def _api_root() -> str:
    base = str(getattr(config, "AUTOPLAY_API_URL", "") or "").strip().rstrip("/")
    if not base:
        return ""
    # Accept either https://host or https://host/api in the environment variable.
    if base.lower().endswith("/api"):
        base = base[:-4].rstrip("/")
    return base


def _extract_results(data) -> list:
    if not isinstance(data, dict):
        return []

    # AloneMusic Search API documents {"result": [...]}.
    for key in ("result", "results", "tracks", "videos"):
        value = data.get(key)
        if isinstance(value, list):
            return value
    return []


async def _api_search(client: aiohttp.ClientSession, base: str, key: str,
                      query: str, limit: int = SEARCH_LIMIT) -> list:
    params = {"q": query, "limit": min(max(int(limit), 1), 20), "api_key": key}

    for attempt in range(1, API_MAX_RETRIES + 1):
        try:
            async with client.get(f"{base}/search", params=params) as response:
                if response.status == 200:
                    payload = await response.json(content_type=None)
                    return _extract_results(payload)

                body = (await response.text())[:200]
                logger.warning("[AutoPlay] Search API HTTP %s: %s", response.status, body)
                if response.status not in API_RETRYABLE:
                    return []
        except (asyncio.TimeoutError, aiohttp.ClientError, ValueError) as exc:
            logger.warning("[AutoPlay] Search API request failed: %s", exc)

        if attempt < API_MAX_RETRIES:
            await asyncio.sleep(API_RETRY_DELAY * attempt)

    return []


def _normalise_results(chat_id: int, results: list, seed_id: str) -> List[dict]:
    found = []
    taken = {item.get("id") for item in _buffer.get(chat_id, [])}
    max_duration = getattr(config, "MAX_DURATION_SECONDS", None)

    for raw in results:
        if not isinstance(raw, dict):
            continue

        candidate = _candidate(
            raw.get("id") or raw.get("video_id") or raw.get("vidid"),
            raw.get("title"),
            raw.get("duration_sec") or raw.get("duration") or raw.get("duration_min"),
            raw.get("channel") or raw.get("artist") or "",
        )
        if not candidate:
            continue

        vid = candidate["id"]
        sec = candidate["duration_sec"]
        if vid == seed_id or vid in taken or _is_dup(chat_id, vid, candidate["title"]):
            continue
        if sec and max_duration and sec > max_duration:
            continue

        taken.add(vid)
        found.append(candidate)

    return found


async def fetch_candidates(chat_id: int, seed: dict) -> List[dict]:
    """
    Priority:
      1) Search for tracks related to the currently playing song.
      2) If that returns too few usable tracks, fill the remaining slots with
         an India/Hindi trending-song search.

    The API documentation exposes /search, not a dedicated recommendations or
    trending endpoint. These are therefore YouTube search results, not a
    guaranteed official trending chart or recommendation feed.
    """
    base = _api_root()
    key = str(getattr(config, "AUTOPLAY_API_KEY", "") or "").strip()
    if not base or not key:
        logger.error("[AutoPlay] AUTOPLAY_API_URL or AUTOPLAY_API_KEY is missing.")
        return []

    seed_id = _seed_id(seed)
    if not seed_id:
        logger.warning("[AutoPlay] Cannot get a valid YouTube ID from the current track.")
        return []

    title = str(seed.get("title") or "").strip()
    channel = str(seed.get("channel") or seed.get("artist") or "").strip()
    language = get_autoplay_lang(chat_id)
    mood = get_autoplay_mood(chat_id)

    related_query = " ".join(
        part for part in (title, channel, "similar songs") if part
    )
    if language == "hindi":
        related_query += " Hindi songs"
    elif language not in ("auto", "any"):
        related_query += f" {language} songs"
    if mood and mood != "any":
        related_query += f" {mood}"

    fallback_query = (
        "India Hindi trending songs latest"
        if language in ("hindi", "auto", "any")
        else f"India {language} trending songs latest"
    )
    if mood and mood != "any":
        fallback_query += f" {mood}"

    timeout = aiohttp.ClientTimeout(total=API_REQUEST_TIMEOUT)
    async with aiohttp.ClientSession(timeout=timeout) as client:
        related_raw = await _api_search(client, base, key, related_query)
        related = _normalise_results(chat_id, related_raw, seed_id)

        # Keep related tracks first. Trending-search results only fill the gap.
        needed = AUTOPLAY_BUFFER_SIZE - len(related)
        fallback = []
        if needed > 0:
            fallback_raw = await _api_search(client, base, key, fallback_query)
            fallback = _normalise_results(chat_id, fallback_raw, seed_id)

        combined = related[:AUTOPLAY_BUFFER_SIZE]
        existing = {item["id"] for item in combined}
        for item in fallback:
            if len(combined) >= AUTOPLAY_BUFFER_SIZE:
                break
            if item["id"] not in existing:
                combined.append(item)
                existing.add(item["id"])

    logger.info(
        "[AutoPlay] Search results: related=%s, fallback=%s, usable=%s",
        len(related_raw), len(fallback), len(combined)
    )
    return combined


async def _fill_buffer(chat_id: int, seed: dict) -> None:
    from ShizuMusic.utils.youtube import schedule_queue_download

    if not is_autoplay(chat_id):
        return

    try:
        candidates = await fetch_candidates(chat_id, seed)
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception("[AutoPlay] Candidate fetch failed")
        return

    if not is_autoplay(chat_id):
        return

    buf = _buffer.setdefault(chat_id, [])
    existing = {item.get("id") for item in buf}
    for candidate in candidates:
        if len(buf) >= AUTOPLAY_BUFFER_SIZE:
            break
        if candidate["id"] in existing:
            continue
        if _is_dup(chat_id, candidate["id"], candidate["title"]):
            continue

        buf.append(candidate)
        existing.add(candidate["id"])
        try:
            schedule_queue_download({"url": candidate["id"]})
        except Exception as exc:
            logger.warning("[AutoPlay] Prefetch download scheduling failed: %s", exc)


def _start_fill(chat_id: int, seed: dict) -> "asyncio.Task":
    task = _tasks.get(chat_id)
    if task and not task.done():
        return task

    task = asyncio.create_task(_fill_buffer(chat_id, seed))
    _tasks[chat_id] = task

    def _cleanup(done_task, cid=chat_id):
        if _tasks.get(cid) is done_task:
            _tasks.pop(cid, None)
        if not done_task.cancelled():
            try:
                error = done_task.exception()
                if error:
                    logger.error("[AutoPlay] Background task crashed: %s", error)
            except Exception:
                logger.exception("[AutoPlay] Could not inspect background task")

    task.add_done_callback(_cleanup)
    return task


def schedule_prefetch(chat_id: int, track: Optional[dict]) -> None:
    try:
        if not isinstance(track, dict) or not is_autoplay(chat_id):
            return

        remember(chat_id, track)
        current_id = _seed_id(track)
        if not current_id:
            return

        # A newly requested song starts a fresh recommendation cycle.
        if str(track.get("requester")) != AUTOPLAY_TAG and _seeds.get(chat_id) != current_id:
            reset_autoplay_state(chat_id)
            _seeds[chat_id] = current_id

        if len(_buffer.get(chat_id, [])) >= AUTOPLAY_BUFFER_SIZE:
            return
        _start_fill(chat_id, track)
    except Exception:
        logger.exception("[AutoPlay] Prefetch scheduling failed")


def _pop_valid(chat_id: int) -> Optional[dict]:
    buf = _buffer.get(chat_id) or []
    try:
        from ShizuMusic.utils.youtube import _cached
    except Exception:
        _cached = None

    # Prefer already downloaded candidates, without changing recommendation order
    # among candidates that have the same cache state.
    for index, candidate in enumerate(buf):
        if _is_dup(chat_id, candidate["id"], candidate["title"]):
            continue
        if _cached is None:
            return buf.pop(index)
        try:
            if _cached(candidate["id"], False):
                return buf.pop(index)
        except Exception:
            return buf.pop(index)

    while buf:
        candidate = buf.pop(0)
        if not _is_dup(chat_id, candidate["id"], candidate["title"]):
            return candidate
    return None


async def autoplay_next(chat_id: int, last_track: Optional[dict]) -> bool:
    try:
        if not isinstance(last_track, dict) or not is_autoplay(chat_id):
            return False

        lock = _locks.setdefault(chat_id, asyncio.Lock())
        async with lock:
            # Do not consume a buffered recommendation if a user queue item exists.
            if get_queue(chat_id):
                return True

            remember(chat_id, last_track)
            item = _pop_valid(chat_id)

            if not item:
                task = _start_fill(chat_id, last_track)
                deadline = asyncio.get_running_loop().time() + FETCH_TIMEOUT
                while (
                    not _buffer.get(chat_id)
                    and not task.done()
                    and asyncio.get_running_loop().time() < deadline
                ):
                    await asyncio.sleep(0.2)
                item = _pop_valid(chat_id)

            if get_queue(chat_id):
                return True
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
            # Keep the recommendation pool tied to the currently playing song;
            # do not recursively change the seed to a recommended song.
            if not _buffer.get(chat_id):
                _start_fill(chat_id, last_track)
            return True

    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception("[AutoPlay] autoplay_next failed")
        return False


AUTOPLAY_LANGS = (
    "auto hindi english punjabi brazilian russian korean japanese spanish arabic "
    "turkish tamil telugu bengali marathi gujarati bhojpuri haryanvi urdu french chinese"
).split()

AUTOPLAY_MOODS = (
    "any romantic sad happy party chill workout bhajan retro rap acoustic funk phonk"
).split()
