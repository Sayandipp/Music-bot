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
import html
from collections import deque
from typing import Dict, List, Optional

import aiohttp
import config

from py_yt import VideosSearch

from ShizuMusic.core.queue import add_to_queue, get_queue
from ShizuMusic.utils.db import (
    get_autoplay_lang as _db_get_lang,
    get_autoplay_mood as _db_get_mood,
    is_autoplay_enabled as _db_get_enabled,
    set_autoplay_enabled as _db_set_enabled,
    set_autoplay_lang as _db_set_lang,
    set_autoplay_mood as _db_set_mood,
)
from ShizuMusic.utils.youtube import (
    extract_video_id,
    schedule_queue_download,
)

logger = logging.getLogger(__name__)

AUTOPLAY_TAG = "🔁 AutoPlay"

AUTOPLAY_BUFFER_SIZE = 5
HISTORY_SIZE = 100
FETCH_TIMEOUT = 35
API_TIMEOUT = 20
API_RETRIES = 3

JIOSAAVN_URL = "https://www.jiosaavn.com/api.php"

_YT_ID = re.compile(r"^[A-Za-z0-9_-]{11}$")

_enabled: Dict[int, bool] = {}
_buffer: Dict[int, List[dict]] = {}
_history: Dict[int, deque] = {}
_tasks: Dict[int, asyncio.Task] = {}
_locks: Dict[int, asyncio.Lock] = {}


# --------------------------------------------------
# AUTOPLAY SETTINGS
# --------------------------------------------------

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
    # Autoplay is Hindi-only.
    _db_set_lang(chat_id, "hindi")
    reset_autoplay_state(chat_id)


def get_autoplay_mood(chat_id: int) -> str:
    # Retained for compatibility. Mood is not used.
    return "any"


def set_autoplay_mood(chat_id: int, mood: str) -> None:
    # Retained for compatibility. Mood is not used.
    reset_autoplay_state(chat_id)


def start_autoplay(chat_id: int) -> None:
    _enabled[chat_id] = True
    _db_set_enabled(chat_id, True)
    _start_fill(chat_id)


def stop_autoplay(chat_id: int) -> None:
    _enabled[chat_id] = False
    _db_set_enabled(chat_id, False)
    reset_autoplay_state(chat_id)


def toggle_autoplay(chat_id: int) -> bool:
    enable = not is_autoplay(chat_id)

    if enable:
        start_autoplay(chat_id)
    else:
        stop_autoplay(chat_id)

    return enable


def reset_autoplay_state(chat_id: int) -> None:
    _buffer.pop(chat_id, None)

    task = _tasks.pop(chat_id, None)

    if task and not task.done():
        task.cancel()


# --------------------------------------------------
# VIDEO / SONG HELPERS
# --------------------------------------------------

def _seed_id(track: Optional[dict]) -> Optional[str]:
    if not isinstance(track, dict):
        return None

    vid = track.get("vidid")

    if isinstance(vid, str) and _YT_ID.fullmatch(vid):
        return vid

    vid = extract_video_id(track.get("url") or "")

    if isinstance(vid, str) and _YT_ID.fullmatch(vid):
        return vid

    return None


def _to_seconds(value) -> int:
    if value is None:
        return 0

    if isinstance(value, (int, float)):
        return int(value)

    try:
        parts = str(value).strip().split(":")
        return sum(
            int(x) * 60 ** i
            for i, x in enumerate(reversed(parts))
        )
    except (ValueError, TypeError):
        return 0


def _fmt_duration(seconds: int) -> str:
    seconds = int(seconds)

    hours, rest = divmod(seconds, 3600)
    minutes, secs = divmod(rest, 60)

    if hours:
        return f"{hours}:{minutes:02d}:{secs:02d}"

    return f"{minutes}:{secs:02d}"


def _remember_id(chat_id: int, vid: str) -> None:
    if not vid:
        return

    history = _history.setdefault(
        chat_id,
        deque(maxlen=HISTORY_SIZE),
    )

    if vid not in history:
        history.append(vid)


def remember(chat_id: int, track: Optional[dict]) -> None:
    vid = _seed_id(track)

    if vid:
        _remember_id(chat_id, vid)


def _is_dup(chat_id: int, vid: str) -> bool:
    if not vid:
        return True

    if vid in _history.get(chat_id, ()):
        return True

    if any(
        _seed_id(track) == vid
        for track in get_queue(chat_id) or []
    ):
        return True

    if any(
        item.get("id") == vid
        for item in _buffer.get(chat_id, [])
    ):
        return True

    return False


# --------------------------------------------------
# JIOSAAVN HINDI TRENDING API
# --------------------------------------------------

async def fetch_trending_songs() -> List[dict]:
    params = {
        "__call": "song.getTrending",
        "_format": "json",
        "_marker": "0",
        "api_version": "4",
        "ctx": "web6dot0",
        "cc": "in",
        "entity_type": "song",
        "entity_language": "hindi",
        "n": "50",
        "p": "1",
    }

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 Chrome/120.0 Safari/537.36"
        ),
        "Accept": "application/json, text/plain, */*",
    }

    timeout = aiohttp.ClientTimeout(total=API_TIMEOUT)

    for attempt in range(API_RETRIES):
        try:
            async with aiohttp.ClientSession(
                timeout=timeout,
                headers=headers,
            ) as session:

                async with session.get(
                    JIOSAAVN_URL,
                    params=params,
                ) as response:

                    if response.status != 200:
                        logger.warning(
                            "[AutoPlay] Trending API HTTP %s",
                            response.status,
                        )
                        continue

                    data = await response.json(
                        content_type=None
                    )

                    if isinstance(data, dict):
                        songs = (
                            data.get("results")
                            or data.get("data")
                            or data.get("songs")
                            or []
                        )
                    elif isinstance(data, list):
                        songs = data
                    else:
                        songs = []

                    if not isinstance(songs, list):
                        return []

                    return [
                        song
                        for song in songs
                        if isinstance(song, dict)
                    ]

        except asyncio.CancelledError:
            raise

        except Exception as error:
            logger.warning(
                "[AutoPlay] Trending API error: %s",
                error,
            )

        if attempt < API_RETRIES - 1:
            await asyncio.sleep(1)

    return []


def _song_details(song: dict) -> Optional[dict]:
    title = (
        song.get("title")
        or song.get("song")
        or ""
    )

    artist = (
        song.get("primary_artists")
        or song.get("subtitle")
        or song.get("artist")
        or ""
    )

    if isinstance(artist, dict):
        artist = artist.get("name") or ""

    title = html.unescape(str(title)).strip()
    artist = html.unescape(str(artist)).strip()

    if not title:
        return None

    return {
        "title": title,
        "artist": artist,
    }


# --------------------------------------------------
# YOUTUBE VIDEO RESOLUTION
# --------------------------------------------------

def _youtube_search(query: str) -> Optional[dict]:
    try:
        results = VideosSearch(
            query,
            limit=5,
        ).result()

        if not isinstance(results, dict):
            return None

        videos = results.get("result") or []

        for video in videos:
            if not isinstance(video, dict):
                continue

            video_id = video.get("id")

            if not isinstance(video_id, str):
                continue

            if not _YT_ID.fullmatch(video_id):
                continue

            title = video.get("title") or query
            duration = video.get("duration") or "0:00"

            return {
                "id": video_id,
                "title": str(title).strip(),
                "duration_sec": _to_seconds(duration),
                "duration_min": duration,
            }

    except Exception as error:
        logger.warning(
            "[AutoPlay] YouTube search error: %s",
            error,
        )

    return None


async def _resolve_song(song: dict) -> Optional[dict]:
    details = _song_details(song)

    if not details:
        return None

    query = details["title"]

    if details["artist"]:
        query += " " + details["artist"]

    query += " official song"

    result = await asyncio.to_thread(
        _youtube_search,
        query,
    )

    if not result:
        return None

    result["source_title"] = details["title"]

    return result


# --------------------------------------------------
# TRENDING BUFFER
# --------------------------------------------------

async def fetch_candidates(chat_id: int) -> List[dict]:
    trending = await fetch_trending_songs()

    if not trending:
        return []

    found = []
    seen = set()

    for song in trending:
        if not is_autoplay(chat_id):
            break

        details = _song_details(song)

        if not details:
            continue

        resolved = await _resolve_song(song)

        if not resolved:
            continue

        vid = resolved["id"]

        if vid in seen or _is_dup(chat_id, vid):
            continue

        duration = resolved["duration_sec"]

        if duration and duration > config.MAX_DURATION_SECONDS:
            continue

        seen.add(vid)

        resolved["title"] = details["title"]

        found.append(resolved)

        if len(found) >= AUTOPLAY_BUFFER_SIZE:
            break

    logger.info(
        "[AutoPlay] Hindi trending songs resolved: %s",
        len(found),
    )

    return found


async def _fill_buffer(chat_id: int) -> None:
    try:
        if not is_autoplay(chat_id):
            return

        buffer = _buffer.setdefault(chat_id, [])

        if len(buffer) >= AUTOPLAY_BUFFER_SIZE:
            return

        candidates = await fetch_candidates(chat_id)

        if not is_autoplay(chat_id):
            return

        for item in candidates:
            if len(buffer) >= AUTOPLAY_BUFFER_SIZE:
                break

            vid = item["id"]

            if _is_dup(chat_id, vid):
                continue

            if any(
                existing["id"] == vid
                for existing in buffer
            ):
                continue

            buffer.append(item)

            try:
                schedule_queue_download({
                    "url": vid,
                })
            except Exception as error:
                logger.warning(
                    "[AutoPlay] Download prefetch error: %s",
                    error,
                )

    except asyncio.CancelledError:
        raise

    except Exception as error:
        logger.warning(
            "[AutoPlay] Buffer error: %s",
            error,
        )


def _start_fill(chat_id: int) -> asyncio.Task:
    task = _tasks.get(chat_id)

    if task and not task.done():
        return task

    task = asyncio.create_task(
        _fill_buffer(chat_id)
    )

    _tasks[chat_id] = task

    def cleanup(done_task, cid=chat_id):
        if _tasks.get(cid) is done_task:
            _tasks.pop(cid, None)

    task.add_done_callback(cleanup)

    return task


def schedule_prefetch(
    chat_id: int,
    track: Optional[dict] = None,
) -> None:
    try:
        if not is_autoplay(chat_id):
            return

        if track:
            remember(chat_id, track)

        if len(_buffer.get(chat_id, [])) < AUTOPLAY_BUFFER_SIZE:
            _start_fill(chat_id)

    except Exception as error:
        logger.warning(
            "[AutoPlay] Prefetch error: %s",
            error,
        )


# --------------------------------------------------
# NEXT TRENDING SONG
# --------------------------------------------------

def _pop_valid(chat_id: int) -> Optional[dict]:
    buffer = _buffer.get(chat_id, [])

    while buffer:
        item = buffer.pop(0)

        if not _is_dup(chat_id, item["id"]):
            return item

    return None


async def autoplay_next(
    chat_id: int,
    last_track: Optional[dict],
) -> bool:

    try:
        if not is_autoplay(chat_id):
            return False

        lock = _locks.setdefault(
            chat_id,
            asyncio.Lock(),
        )

        async with lock:

            remember(chat_id, last_track)

            # Manual queue always gets priority.
            if get_queue(chat_id):
                schedule_prefetch(chat_id)
                return True

            item = _pop_valid(chat_id)

            if not item:
                task = _start_fill(chat_id)

                deadline = (
                    asyncio.get_running_loop().time()
                    + FETCH_TIMEOUT
                )

                while (
                    not _buffer.get(chat_id)
                    and not task.done()
                    and asyncio.get_running_loop().time() < deadline
                ):
                    await asyncio.sleep(0.2)

                # Check manual queue again after waiting.
                if get_queue(chat_id):
                    return True

                item = _pop_valid(chat_id)

            if not item or not is_autoplay(chat_id):
                return False

            # Final duplicate check before queue insertion.
            if _is_dup(chat_id, item["id"]):
                return False

            add_to_queue(
                chat_id,
                {
                    "url": (
                        "https://www.youtube.com/watch?v="
                        + item["id"]
                    ),
                    "title": item["title"],
                    "duration": item["duration_min"],
                    "duration_seconds": item["duration_sec"],
                    "requester": AUTOPLAY_TAG,
                    "requester_id": (
                        (last_track or {}).get("requester_id") or 0
                    ),
                    "thumbnail": (
                        "https://i.ytimg.com/vi/"
                        + item["id"]
                        + "/hqdefault.jpg"
                    ),
                    "vidid": item["id"],
                },
            )

            _remember_id(chat_id, item["id"])

            # Prepare the next Hindi trending batch.
            _start_fill(chat_id)

            return True

    except asyncio.CancelledError:
        raise

    except Exception as error:
        logger.warning(
            "[AutoPlay] autoplay_next failed: %s",
            error,
        )
        return False


# --------------------------------------------------
# COMPATIBILITY
# --------------------------------------------------

AUTOPLAY_LANGS = ["hindi"]
AUTOPLAY_MOODS = ["any"]
