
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
import re
from collections import deque
from difflib import SequenceMatcher
from typing import Dict, List, Optional

import aiohttp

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

AUTOPLAY_URL = os.getenv("AUTOPLAY_URL", "").strip().rstrip("/")
AUTOPLAY_KEY = os.getenv("AUTOPLAY_KEY", "").strip()

AUTOPLAY_BUFFER_SIZE = 5
HISTORY_SIZE = 500
FETCH_TIMEOUT = 35
API_REQUEST_TIMEOUT = 20
API_MAX_RETRIES = 3
API_RETRY_DELAY = 1
API_RETRYABLE = (408, 425, 429, 500, 502, 503, 504)
SEARCH_LIMIT = 20

_YT_ID = re.compile(r"^[A-Za-z0-9_-]{11}$")

_enabled: Dict[int, bool] = {}
_buffer: Dict[int, List[dict]] = {}
_history: Dict[int, deque] = {}
_played_ids: Dict[int, set] = {}
_played_titles: Dict[int, set] = {}
_tasks: Dict[int, asyncio.Task] = {}
_locks: Dict[int, asyncio.Lock] = {}


def is_autoplay(chat_id: int) -> bool:
    mode = _enabled.get(chat_id)

    if mode is None:
        mode = bool(_db_get_enabled(chat_id))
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

    if len(_buffer.get(chat_id, [])) < AUTOPLAY_BUFFER_SIZE:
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
    enabled = not is_autoplay(chat_id)

    if enabled:
        start_autoplay(chat_id)
    else:
        stop_autoplay(chat_id)

    return enabled


def _seed_id(track: Optional[dict]) -> Optional[str]:
    if not isinstance(track, dict):
        return None

    vid = (
        track.get("vidid")
        or track.get("video_id")
        or track.get("id")
    )

    if isinstance(vid, str) and _YT_ID.fullmatch(vid):
        return vid

    try:
        vid = extract_video_id(
            track.get("url")
            or track.get("link")
            or ""
        )
    except Exception:
        vid = None

    return vid if isinstance(vid, str) and _YT_ID.fullmatch(vid) else None


def _to_seconds(value) -> int:
    if value is None:
        return 0

    if isinstance(value, (int, float)):
        return max(0, int(value))

    try:
        parts = [
            int(part)
            for part in str(value).strip().split(":")
        ]

        if not parts or any(part < 0 for part in parts):
            return 0

        total = 0

        for part in parts:
            total = total * 60 + part

        return total

    except (TypeError, ValueError):
        return 0


def _fmt_duration(seconds: int) -> str:
    seconds = max(0, int(seconds))
    hours, remainder = divmod(seconds, 3600)
    minutes, secs = divmod(remainder, 60)

    return (
        f"{hours}:{minutes:02d}:{secs:02d}"
        if hours
        else f"{minutes}:{secs:02d}"
    )


def _candidate(
    vid,
    title,
    duration,
    channel="",
) -> Optional[dict]:
    if not isinstance(vid, str):
        return None

    if not _YT_ID.fullmatch(vid) or not title:
        return None

    seconds = _to_seconds(duration)

    if isinstance(channel, dict):
        channel = channel.get("name") or ""

    return {
        "id": vid,
        "title": str(title).strip(),
        "duration_sec": seconds,
        "duration_min": (
            _fmt_duration(seconds) if seconds else "0:00"
        ),
        "channel": str(channel or "").strip(),
    }


def _normalise_text(value: str) -> str:
    value = str(value or "").lower()
    value = re.sub(r"[^\w\s]", " ", value, flags=re.UNICODE)
    return re.sub(r"\s+", " ", value).strip()


def _title_key(title: str) -> str:
    title = _normalise_text(title)

    title = re.sub(
        r"\b(official music video|official video|official audio|"
        r"lyrics video|lyric video|lyrics|audio|visualizer|"
        r"4k|hd|full song|music video)\b",
        " ",
        title,
    )

    return re.sub(r"\s+", " ", title).strip()


def _title_is_duplicate(title_key: str, previous: set) -> bool:
    if not title_key:
        return False

    if title_key in previous:
        return True

    if len(title_key) >= 12:
        for old in previous:
            if (
                len(old) >= 12
                and SequenceMatcher(
                    None,
                    title_key,
                    old,
                ).ratio() >= 0.96
            ):
                return True

    return False


def remember(chat_id: int, track: Optional[dict]) -> None:
    if not isinstance(track, dict):
        return

    vid = _seed_id(track)
    title = str(track.get("title") or "").strip()

    if not vid and not title:
        return

    if vid:
        _played_ids.setdefault(chat_id, set()).add(vid)

    key = _title_key(title)

    if key:
        _played_titles.setdefault(chat_id, set()).add(key)

    history = _history.setdefault(
        chat_id,
        deque(maxlen=HISTORY_SIZE),
    )

    if not history or history[-1].get("vidid") != vid:
        history.append({
            "vidid": vid,
            "title": title,
        })


def _is_dup(
    chat_id: int,
    vid: str,
    title: str = "",
) -> bool:
    if not vid or vid in _played_ids.get(chat_id, set()):
        return True

    key = _title_key(title)

    if _title_is_duplicate(
        key,
        _played_titles.get(chat_id, set()),
    ):
        return True

    for queued in get_queue(chat_id) or []:
        if not isinstance(queued, dict):
            continue

        if _seed_id(queued) == vid:
            return True

        queued_key = _title_key(
            queued.get("title") or ""
        )

        if key and queued_key:
            if key == queued_key:
                return True

            if (
                min(len(key), len(queued_key)) >= 12
                and SequenceMatcher(
                    None,
                    key,
                    queued_key,
                ).ratio() >= 0.96
            ):
                return True

    return False


def _is_hindi_song(track: dict) -> bool:
    language = str(
        track.get("language")
        or track.get("lang")
        or ""
    ).strip().lower()

    if language:
        return language in ("hindi", "hi")

    title = str(
        track.get("title")
        or track.get("name")
        or ""
    )

    return bool(
        re.search(r"[\u0900-\u097f]", title)
    )


def _extract_results(data) -> list:
    if isinstance(data, list):
        return data

    if not isinstance(data, dict):
        return []

    for key in (
        "result",
        "results",
        "tracks",
        "videos",
    ):
        result = data.get(key)

        if isinstance(result, list):
            return result

    return []


async def _search(
    client: aiohttp.ClientSession,
    query: str,
) -> list:
    if not AUTOPLAY_URL or not AUTOPLAY_KEY:
        logger.error(
            "[AutoPlay] AUTOPLAY_URL or AUTOPLAY_KEY is missing."
        )
        return []

    params = {
        "q": query,
        "limit": SEARCH_LIMIT,
        "api_key": AUTOPLAY_KEY,
    }

    for attempt in range(1, API_MAX_RETRIES + 1):
        try:
            async with client.get(
                f"{AUTOPLAY_URL}/search",
                params=params,
            ) as response:

                if response.status == 200:
                    data = await response.json(
                        content_type=None
                    )
                    return _extract_results(data)

                body = (await response.text())[:180]

                logger.warning(
                    "[AutoPlay] Search API HTTP %s: %s",
                    response.status,
                    body,
                )

                if response.status not in API_RETRYABLE:
                    return []

        except (
            asyncio.TimeoutError,
            aiohttp.ClientError,
            ValueError,
        ) as exc:
            logger.warning(
                "[AutoPlay] Search API request failed: %s",
                exc,
            )

        if attempt < API_MAX_RETRIES:
            await asyncio.sleep(
                API_RETRY_DELAY * attempt
            )

    return []


def _parse_search_results(
    chat_id: int,
    raw_results: list,
) -> List[dict]:
    found = []
    local_seen = set()

    buffered_ids = {
        item.get("id")
        for item in _buffer.get(chat_id, [])
    }

    max_duration = None

    for raw in raw_results:
        if not isinstance(raw, dict):
            continue

        if not _is_hindi_song(raw):
            continue

        candidate = _candidate(
            raw.get("id")
            or raw.get("video_id")
            or raw.get("vidid"),
            raw.get("title")
            or raw.get("name"),
            raw.get("duration_sec")
            or raw.get("duration")
            or raw.get("duration_min"),
            raw.get("channel")
            or raw.get("artist")
            or "",
        )

        if not candidate:
            continue

        vid = candidate["id"]
        seconds = candidate["duration_sec"]

        if vid in local_seen or vid in buffered_ids:
            continue

        if seconds and max_duration and seconds > max_duration:
            continue

        if _is_dup(
            chat_id,
            vid,
            candidate["title"],
        ):
            continue

        local_seen.add(vid)
        found.append(candidate)

        if len(found) >= AUTOPLAY_BUFFER_SIZE:
            break

    return found


async def fetch_candidates(
    chat_id: int,
    seed: Optional[dict] = None,
) -> List[dict]:
    if not AUTOPLAY_URL or not AUTOPLAY_KEY:
        logger.error(
            "[AutoPlay] API URL or KEY is missing."
        )
        return []

    query = "Hindi trending songs"

    timeout = aiohttp.ClientTimeout(
        total=API_REQUEST_TIMEOUT
    )

    async with aiohttp.ClientSession(
        timeout=timeout
    ) as client:
        raw = await _search(client, query)

    candidates = _parse_search_results(
        chat_id,
        raw,
    )

    logger.info(
        "[AutoPlay] Hindi trending search results: %s",
        len(candidates),
    )

    return candidates[:AUTOPLAY_BUFFER_SIZE]


async def _fill_buffer(chat_id: int) -> None:
    if not is_autoplay(chat_id):
        return

    try:
        from ShizuMusic.utils.youtube import schedule_queue_download

        candidates = await fetch_candidates(chat_id)

    except asyncio.CancelledError:
        raise

    except Exception:
        logger.exception(
            "[AutoPlay] Candidate fetch failed"
        )
        return

    if not is_autoplay(chat_id):
        return

    buffer = _buffer.setdefault(chat_id, [])

    existing = {
        item.get("id")
        for item in buffer
    }

    for candidate in candidates:
        if len(buffer) >= AUTOPLAY_BUFFER_SIZE:
            break

        vid = candidate["id"]

        if vid in existing:
            continue

        if _is_dup(
            chat_id,
            vid,
            candidate["title"],
        ):
            continue

        buffer.append(candidate)
        existing.add(vid)

        try:
            schedule_queue_download({
                "url": vid,
            })

        except Exception as exc:
            logger.warning(
                "[AutoPlay] Download prefetch scheduling failed: %s",
                exc,
            )


def _start_fill(
    chat_id: int,
    seed: Optional[dict] = None,
) -> asyncio.Task:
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

        if not done_task.cancelled():
            try:
                error = done_task.exception()

                if error:
                    logger.error(
                        "[AutoPlay] Background task failed: %s",
                        error,
                    )

            except Exception:
                logger.exception(
                    "[AutoPlay] Task cleanup failed"
                )

    task.add_done_callback(cleanup)

    return task


def schedule_prefetch(
    chat_id: int,
    track: Optional[dict],
) -> None:
    try:
        if not is_autoplay(chat_id):
            return

        if isinstance(track, dict):
            remember(chat_id, track)

        if len(_buffer.get(chat_id, [])) < AUTOPLAY_BUFFER_SIZE:
            _start_fill(chat_id)

    except Exception:
        logger.exception(
            "[AutoPlay] Prefetch scheduling failed"
        )


def _pop_valid(chat_id: int) -> Optional[dict]:
    buffer = _buffer.get(chat_id) or []

    while buffer:
        candidate = buffer.pop(0)

        if not _is_dup(
            chat_id,
            candidate["id"],
            candidate["title"],
        ):
            return candidate

    return None


async def autoplay_next(
    chat_id: int,
    last_track: Optional[dict],
) -> bool:
    try:
        if (
            not isinstance(last_track, dict)
            or not is_autoplay(chat_id)
        ):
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
                if item:
                    _buffer.setdefault(
                        chat_id,
                        [],
                    ).insert(0, item)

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
                    last_track.get("requester_id") or 0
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

            if len(_buffer.get(chat_id, [])) < AUTOPLAY_BUFFER_SIZE:
                _start_fill(chat_id)

            return True

    except asyncio.CancelledError:
        raise

    except Exception:
        logger.exception(
            "[AutoPlay] autoplay_next failed"
        )
        return False


AUTOPLAY_LANGS = ["hindi"]
AUTOPLAY_MOODS = ["any"]
