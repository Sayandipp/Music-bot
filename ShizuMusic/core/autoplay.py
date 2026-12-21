"""
SHIZUMUSIC

(c) 2026 BAD MUNDA

Developed with love by Bad Munda

Do not remove or alter the original credits.

Copyright (c) 2026 Bad Munda. All rights reserved.
"""

import asyncio
import logging
import aiohttp
import re
from collections import deque
from typing import Dict, List, Optional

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
from ShizuMusic.utils.youtube import extract_video_id

logger = logging.getLogger(__name__)

AUTOPLAY_TAG = "🔁 AutoPlay"

AUTOPLAY_BUFFER_SIZE = 5
HISTORY_SIZE = 100
FETCH_TIMEOUT = 40
API_REQUEST_TIMEOUT = 20
API_MAX_RETRIES = 3
API_RETRY_DELAY = 1

JIOSAAVN_URL = "https://www.jiosaavn.com/api.php"

_YT_ID = re.compile(r"^[A-Za-z0-9_-]{11}$")

_enabled: Dict[int, bool] = {}
_buffer: Dict[int, List[dict]] = {}
_history: Dict[int, deque] = {}
_tasks: Dict[int, "asyncio.Task"] = {}
_locks: Dict[int, asyncio.Lock] = {}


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
    _db_set_lang(chat_id, "hindi")
    reset_autoplay_state(chat_id)


def get_autoplay_mood(chat_id: int) -> str:
    return "any"


def set_autoplay_mood(chat_id: int, mood: str) -> None:
    _db_set_mood(chat_id, "any")
    reset_autoplay_state(chat_id)


def start_autoplay(chat_id: int) -> None:
    _enabled[chat_id] = True
    _db_set_enabled(chat_id, True)
    _start_fill(chat_id)


def stop_autoplay(chat_id: int) -> None:
    _enabled[chat_id] = False
    _db_set_enabled(chat_id, False)
    reset_autoplay_state(chat_id)


def reset_autoplay_state(chat_id: int) -> None:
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

    vid = track.get("vidid")

    if isinstance(vid, str) and _YT_ID.fullmatch(vid):
        return vid

    vid = extract_video_id(track.get("url") or "")
    return vid if isinstance(vid, str) and _YT_ID.fullmatch(vid) else None


def _to_seconds(value) -> int:
    if value is None:
        return 0

    if isinstance(value, (int, float)):
        return int(value)

    try:
        return sum(
            int(x) * 60 ** i
            for i, x in enumerate(
                reversed(str(value).strip().split(":"))
            )
        )
    except Exception:
        return 0


def _fmt_duration(sec: int) -> str:
    sec = int(sec)
    h, rest = divmod(sec, 3600)
    m, s = divmod(rest, 60)

    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


def _candidate(
    vid: str,
    title: str,
    duration: int,
    channel: str = "",
) -> Optional[dict]:
    if not vid or not title:
        return None

    sec = _to_seconds(duration)

    return {
        "id": vid,
        "title": str(title).strip(),
        "duration_sec": sec,
        "duration_min": _fmt_duration(sec) if sec else "0:00",
        "channel": str(channel or "").lower(),
    }


def remember(chat_id: int, track: Optional[dict]) -> None:
    if not isinstance(track, dict):
        return

    vid = _seed_id(track)
    title = track.get("title") or ""

    if not vid:
        return

    hist = _history.setdefault(
        chat_id,
        deque(maxlen=HISTORY_SIZE),
    )

    if any(item["vidid"] == vid for item in hist):
        return

    hist.append({
        "vidid": vid,
        "title": title,
    })


def _is_dup(chat_id: int, vid: str, title: str = "") -> bool:
    if not vid:
        return True

    if any(
        item["vidid"] == vid
        for item in _history.get(chat_id, ())
    ):
        return True

    if any(
        _seed_id(track) == vid
        for track in get_queue(chat_id) or []
    ):
        return True

    if any(
        item["id"] == vid
        for item in _buffer.get(chat_id, [])
    ):
        return True

    return False


async def _fetch_hindi_trending() -> List[dict]:
    params = {
        "__call": "song.getTrending",
        "entity_type": "song",
        "entity_language": "hindi",
        "n": "50",
        "p": "1",
        "api_version": "4",
        "_format": "json",
        "_marker": "0",
        "ctx": "web6dot0",
        "cc": "in",
    }

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json, text/plain, */*",
    }

    timeout = aiohttp.ClientTimeout(
        total=API_REQUEST_TIMEOUT
    )

    async with aiohttp.ClientSession(
        timeout=timeout,
        headers=headers,
    ) as client:

        for attempt in range(1, API_MAX_RETRIES + 1):
            try:
                async with client.get(
                    JIOSAAVN_URL,
                    params=params,
                ) as response:

                    if response.status != 200:
                        logger.warning(
                            "[AutoPlay] Trending API HTTP %s",
                            response.status,
                        )
                    else:
                        data = await response.json(
                            content_type=None
                        )

                        if isinstance(data, list):
                            return data

                        if isinstance(data, dict):
                            tracks = (
                                data.get("results")
                                or data.get("songs")
                                or data.get("data")
                                or []
                            )

                            if isinstance(tracks, list):
                                return tracks

                        logger.warning(
                            "[AutoPlay] Invalid trending response"
                        )
                        return []

            except (
                asyncio.TimeoutError,
                aiohttp.ClientError,
                ValueError,
            ) as e:
                logger.warning(
                    "[AutoPlay] Trending request failed: %s",
                    e,
                )

            if attempt < API_MAX_RETRIES:
                await asyncio.sleep(API_RETRY_DELAY)

    return []


async def _youtube_search(song: dict) -> Optional[dict]:
    title = str(song.get("title") or "").strip()

    artists = (
        song.get("primary_artists")
        or song.get("singers")
        or song.get("artist")
        or song.get("subtitle")
        or ""
    )

    if isinstance(artists, list):
        artists = ", ".join(
            str(item.get("name") or item)
            if isinstance(item, dict)
            else str(item)
            for item in artists
        )

    if isinstance(artists, dict):
        artists = artists.get("name") or ""

    query = f"{title} {artists} official audio"

    try:
        result = await asyncio.to_thread(
            lambda: VideosSearch(query, limit=5).result()
        )

        videos = result.get("result", [])

        if not isinstance(videos, list):
            return None

        for video in videos:
            if not isinstance(video, dict):
                continue

            vid = video.get("id")

            if not isinstance(vid, str):
                continue

            if not _YT_ID.fullmatch(vid):
                continue

            duration = _to_seconds(
                video.get("duration")
            )

            if duration and duration > 900:
                continue

            channel = video.get("channel") or {}

            if isinstance(channel, dict):
                channel = channel.get("name") or ""

            return _candidate(
                vid,
                title,
                duration,
                channel,
            )

    except Exception as e:
        logger.warning(
            "[AutoPlay] YouTube search failed: %s",
            e,
        )

    return None


async def fetch_candidates(
    chat_id: int,
    seed: Optional[dict] = None,
) -> List[dict]:
    if not is_autoplay(chat_id):
        return []

    trending = await _fetch_hindi_trending()

    if not trending:
        logger.warning(
            "[AutoPlay] No Hindi trending songs received"
        )
        return []

    found = []

    for song in trending:
        if not isinstance(song, dict):
            continue

        language = str(
            song.get("language") or ""
        ).strip().lower()

        if language != "hindi":
            continue

        title = (
            song.get("title")
            or song.get("song")
            or song.get("name")
            or ""
        )

        if not title:
            continue

        youtube_song = await _youtube_search({
            **song,
            "title": title,
        })

        if not youtube_song:
            continue

        vid = youtube_song["id"]

        if _is_dup(chat_id, vid, title):
            continue

        if any(
            item["id"] == vid
            for item in found
        ):
            continue

        found.append(youtube_song)

        if len(found) >= AUTOPLAY_BUFFER_SIZE:
            break

    logger.info(
        "[AutoPlay] Hindi trending: %s, usable: %s",
        len(trending),
        len(found),
    )

    return found


async def _fill_buffer(chat_id: int) -> None:
    try:
        if not is_autoplay(chat_id):
            return

        from ShizuMusic.utils.youtube import schedule_queue_download

        candidates = await fetch_candidates(chat_id)

        if not is_autoplay(chat_id):
            return

        buf = _buffer.setdefault(chat_id, [])

        for item in candidates:
            if len(buf) >= AUTOPLAY_BUFFER_SIZE:
                break

            if _is_dup(
                chat_id,
                item["id"],
                item["title"],
            ):
                continue

            buf.append(item)

            try:
                schedule_queue_download({
                    "url": item["id"]
                })
            except Exception as e:
                logger.warning(
                    "[AutoPlay] Download prefetch failed: %s",
                    e,
                )

    except asyncio.CancelledError:
        raise

    except Exception as e:
        logger.warning(
            "[AutoPlay] Buffer fill failed: %s",
            e,
        )


def _start_fill(
    chat_id: int,
    seed: Optional[dict] = None,
) -> "asyncio.Task":
    task = _tasks.get(chat_id)

    if task and not task.done():
        return task

    task = asyncio.create_task(
        _fill_buffer(chat_id)
    )

    _tasks[chat_id] = task

    def _cleanup(t, cid=chat_id):
        if _tasks.get(cid) is t:
            _tasks.pop(cid, None)

    task.add_done_callback(_cleanup)

    return task


def schedule_prefetch(
    chat_id: int,
    track: Optional[dict],
) -> None:
    try:
        if not is_autoplay(chat_id):
            return

        if track:
            remember(chat_id, track)

        if len(_buffer.get(chat_id, [])) >= AUTOPLAY_BUFFER_SIZE:
            return

        _start_fill(chat_id)

    except Exception as e:
        logger.warning(
            "[AutoPlay] Prefetch error: %s",
            e,
        )


def _pop_valid(chat_id: int) -> Optional[dict]:
    buf = _buffer.get(chat_id) or []

    for index, item in enumerate(buf):
        if not _is_dup(
            chat_id,
            item["id"],
            item["title"],
        ):
            return buf.pop(index)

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
                    if get_queue(chat_id):
                        return True

                    await asyncio.sleep(0.2)

                item = _pop_valid(chat_id)

            # Check manual queue again before adding autoplay.
            if get_queue(chat_id):
                return True

            if not item or not is_autoplay(chat_id):
                return False

            if _is_dup(
                chat_id,
                item["id"],
                item["title"],
            ):
                return False

            add_to_queue(chat_id, {
                "url": (
                    "https://www.youtube.com/watch?v="
                    f"{item['id']}"
                ),
                "title": item["title"],
                "duration": item["duration_min"],
                "duration_seconds": item["duration_sec"],
                "requester": AUTOPLAY_TAG,
                "requester_id": (
                    last_track.get("requester_id", 0)
                    if isinstance(last_track, dict)
                    else 0
                ),
                "thumbnail": (
                    "https://i.ytimg.com/vi/"
                    f"{item['id']}/hqdefault.jpg"
                ),
                "vidid": item["id"],
            })

            remember(chat_id, {
                "vidid": item["id"],
                "title": item["title"],
            })

            _start_fill(chat_id)

            return True

    except Exception as e:
        logger.warning(
            "[AutoPlay] autoplay_next failed: %s",
            e,
        )
        return False


AUTOPLAY_LANGS = ["hindi"]
AUTOPLAY_MOODS = ["any"]
