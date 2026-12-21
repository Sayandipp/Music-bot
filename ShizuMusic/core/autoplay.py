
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

API_RETRYABLE = (
    408, 425, 429, 500, 502, 503, 504
)

_YT_ID = re.compile(r"^[A-Za-z0-9_-]{11}$")


# ============================================================
# AUTOPLAY STATE
# ============================================================

_enabled: Dict[int, bool] = {}
_buffer: Dict[int, List[dict]] = {}
_history: Dict[int, deque] = {}
_tasks: Dict[int, asyncio.Task] = {}
_locks: Dict[int, asyncio.Lock] = {}
_seeds: Dict[int, str] = {}


# ============================================================
# SETTINGS
# ============================================================

AUTOPLAY_LANGS = """
auto hindi english punjabi brazilian russian korean japanese
spanish arabic turkish tamil telugu bengali marathi gujarati
bhojpuri haryanvi urdu french chinese
""".split()

AUTOPLAY_MOODS = """
any romantic sad happy party chill workout bhajan retro
rap acoustic funk phonk
""".split()


def is_autoplay(chat_id: int) -> bool:
    if chat_id in _enabled:
        return _enabled[chat_id]

    try:
        enabled = bool(_db_get_enabled(chat_id))
    except Exception:
        enabled = False

    _enabled[chat_id] = enabled
    return enabled


def start_autoplay(chat_id: int) -> None:
    _enabled[chat_id] = True
    _db_set_enabled(chat_id, True)

    queue = get_queue(chat_id) or []

    if queue:
        schedule_prefetch(chat_id, queue[0])


def stop_autoplay(chat_id: int) -> None:
    _enabled[chat_id] = False
    _db_set_enabled(chat_id, False)

    reset_autoplay_state(chat_id)


def toggle_autoplay(chat_id: int) -> bool:
    if is_autoplay(chat_id):
        stop_autoplay(chat_id)
        return False

    start_autoplay(chat_id)
    return True


def get_autoplay_lang(chat_id: int) -> str:
    try:
        lang = _db_get_lang(chat_id)
    except Exception:
        lang = None

    lang = str(lang or "hindi").strip().lower()

    if lang not in AUTOPLAY_LANGS:
        return "hindi"

    return lang


def set_autoplay_lang(chat_id: int, lang: str) -> None:
    lang = str(lang).strip().lower()

    if lang not in AUTOPLAY_LANGS:
        raise ValueError("Unsupported autoplay language")

    _db_set_lang(chat_id, lang)
    reset_autoplay_state(chat_id)


def get_autoplay_mood(chat_id: int) -> str:
    try:
        mood = _db_get_mood(chat_id)
    except Exception:
        mood = None

    mood = str(mood or "any").strip().lower()

    return mood if mood in AUTOPLAY_MOODS else "any"


def set_autoplay_mood(chat_id: int, mood: str) -> None:
    mood = str(mood).strip().lower()

    if mood not in AUTOPLAY_MOODS:
        raise ValueError("Unsupported autoplay mood")

    _db_set_mood(chat_id, mood)
    reset_autoplay_state(chat_id)


def reset_autoplay_state(chat_id: int) -> None:
    _seeds.pop(chat_id, None)
    _buffer.pop(chat_id, None)

    task = _tasks.pop(chat_id, None)

    if task and not task.done():
        task.cancel()


# ============================================================
# SONG HELPERS
# ============================================================

def _valid_video_id(video_id) -> bool:
    return (
        isinstance(video_id, str)
        and bool(_YT_ID.fullmatch(video_id))
    )


def _seed_id(track: Optional[dict]) -> Optional[str]:
    if not isinstance(track, dict):
        return None

    vid = track.get("vidid")

    if _valid_video_id(vid):
        return vid

    try:
        vid = extract_video_id(track.get("url") or "")
    except Exception:
        return None

    return vid if _valid_video_id(vid) else None


def _to_seconds(value) -> int:
    if value is None:
        return 0

    if isinstance(value, (int, float)):
        return int(value)

    try:
        parts = str(value).strip().split(":")

        return sum(
            int(part) * (60 ** index)
            for index, part in enumerate(reversed(parts))
        )

    except (ValueError, TypeError):
        return 0


def _format_duration(seconds: int) -> str:
    seconds = max(0, int(seconds))

    hours, remainder = divmod(seconds, 3600)
    minutes, secs = divmod(remainder, 60)

    if hours:
        return f"{hours}:{minutes:02d}:{secs:02d}"

    return f"{minutes}:{secs:02d}"


def _candidate(
    video_id,
    title,
    duration=0,
    channel="",
) -> Optional[dict]:

    if not _valid_video_id(video_id):
        return None

    if not isinstance(title, str) or not title.strip():
        return None

    seconds = _to_seconds(duration)

    return {
        "id": video_id,
        "title": title.strip(),
        "duration_sec": seconds,
        "duration_min": _format_duration(seconds),
        "channel": str(channel or "").strip(),
    }


# ============================================================
# LANGUAGE DETECTION
# ============================================================

def _detect_language(text: str) -> Optional[str]:
    text = str(text or "")

    if not text:
        return None

    scripts = {
        "bengali": r"[\u0980-\u09FF]",
        "hindi": r"[\u0900-\u097F]",
        "tamil": r"[\u0B80-\u0BFF]",
        "telugu": r"[\u0C00-\u0C7F]",
        "arabic": r"[\u0600-\u06FF]",
        "chinese": r"[\u4E00-\u9FFF]",
        "japanese": r"[\u3040-\u30FF]",
        "korean": r"[\uAC00-\uD7AF]",
    }

    for language, pattern in scripts.items():
        if re.search(pattern, text):
            return language

    return None


def _track_language(
    track: dict,
    chat_id: int,
) -> str:

    title = track.get("title") or ""

    detected = _detect_language(title)

    if detected:
        return detected

    return get_autoplay_lang(chat_id)


# ============================================================
# CATEGORY DETECTION
# ============================================================

_CATEGORY_KEYWORDS = {
    "romantic": (
        "love", "romantic", "lover", "ishq",
        "pyaar", "prem", "valentine",
    ),

    "sad": (
        "sad", "heartbreak", "broken",
        "bewafa", "alone", "cry",
    ),

    "party": (
        "party", "dance", "club", "dj",
        "remix", "disco",
    ),

    "rap": (
        "rap", "hip hop", "hip-hop",
        "rapper", "freestyle",
    ),

    "devotional": (
        "bhajan", "bhakti", "devotional",
        "krishna", "shiv", "hanuman",
    ),

    "chill": (
        "chill", "lofi", "lo-fi",
        "relax", "acoustic",
    ),

    "workout": (
        "workout", "gym", "motivation",
        "energetic",
    ),

    "retro": (
        "retro", "old songs", "classic",
        "90s", "80s",
    ),
}


def _track_category(track: dict) -> str:
    title = str(track.get("title") or "").lower()

    channel = track.get("channel") or ""

    if isinstance(channel, dict):
        channel = channel.get("name") or ""

    text = f"{title} {channel}".lower()

    for category, keywords in _CATEGORY_KEYWORDS.items():
        if any(keyword in text for keyword in keywords):
            return category

    return "general"


def _track_profile(
    track: dict,
    chat_id: int,
) -> dict:

    return {
        "language": _track_language(track, chat_id),
        "category": _track_category(track),
    }


# ============================================================
# DUPLICATE HISTORY
# ============================================================

def remember(
    chat_id: int,
    track: Optional[dict],
) -> None:

    if not isinstance(track, dict):
        return

    vid = _seed_id(track)

    if not vid:
        return

    title = str(track.get("title") or "")

    history = _history.setdefault(
        chat_id,
        deque(maxlen=HISTORY_SIZE),
    )

    if history and history[-1]["vidid"] == vid:
        return

    history.append({
        "vidid": vid,
        "title": title,
    })


def _is_dup(
    chat_id: int,
    video_id: str,
    title: str = "",
) -> bool:

    if not _valid_video_id(video_id):
        return True

    for item in _history.get(chat_id, ()):
        if item.get("vidid") == video_id:
            return True

    for item in get_queue(chat_id) or []:
        if _seed_id(item) == video_id:
            return True

    for item in _buffer.get(chat_id, []):
        if item.get("id") == video_id:
            return True

    return False


# ============================================================
# API REQUEST
# ============================================================

async def _api_request(
    seed: dict,
    language: str = "auto",
) -> List[dict]:

    base = str(
        getattr(config, "AUTOPLAY_API_URL", "") or ""
    ).rstrip("/")

    key = getattr(config, "AUTOPLAY_API_KEY", "")

    if not base or not key:
        logger.error("[AutoPlay] API configuration missing.")
        return []

    if base.endswith("/api"):
        base = base[:-4]

    video_id = _seed_id(seed)

    if not video_id:
        return []

    params = {
        "video_id": video_id,
        "api_key": key,
        "language": language,
        "lang": "hi" if language == "hindi" else language,
        "region": "IN",
    }

    timeout = aiohttp.ClientTimeout(
        total=API_REQUEST_TIMEOUT
    )

    async with aiohttp.ClientSession(timeout=timeout) as session:

        for attempt in range(1, API_MAX_RETRIES + 1):

            try:
                async with session.get(
                    f"{base}/autoplay",
                    params=params,
                ) as response:

                    if response.status == 200:
                        data = await response.json()

                        if not isinstance(data, dict):
                            return []

                        tracks = (
                            data.get("result")
                            or data.get("tracks")
                            or []
                        )

                        return tracks if isinstance(tracks, list) else []

                    body = (await response.text())[:200]

                    logger.warning(
                        "[AutoPlay] API HTTP %s: %s",
                        response.status,
                        body,
                    )

                    if response.status not in API_RETRYABLE:
                        return []

            except (
                asyncio.TimeoutError,
                aiohttp.ClientError,
                ValueError,
            ) as error:

                logger.warning(
                    "[AutoPlay] API request failed: %s",
                    error,
                )

            if attempt < API_MAX_RETRIES:
                await asyncio.sleep(
                    API_RETRY_DELAY * attempt
                )

    return []


# ============================================================
# API RESULT PARSER
# ============================================================

def _parse_tracks(
    chat_id: int,
    seed: dict,
    tracks: List[dict],
) -> List[dict]:

    seed_id = _seed_id(seed)

    found = []
    taken = set()

    for track in tracks:

        if not isinstance(track, dict):
            continue

        video_id = (
            track.get("id")
            or track.get("video_id")
        )

        title = track.get("title") or ""

        if not _valid_video_id(video_id):
            continue

        if video_id == seed_id or video_id in taken:
            continue

        if _is_dup(chat_id, video_id, title):
            continue

        duration = _to_seconds(
            track.get("duration")
        )

        maximum = getattr(
            config,
            "MAX_DURATION_SECONDS",
            0,
        )

        if maximum and duration and duration > maximum:
            continue

        channel = track.get("channel") or track.get("artist") or ""

        if isinstance(channel, dict):
            channel = channel.get("name") or ""

        candidate = _candidate(
            video_id,
            title,
            duration,
            channel,
        )

        if candidate:
            taken.add(video_id)
            found.append(candidate)

    return found


# ============================================================
# MOOD FILTER
# ============================================================

_MOOD_WORDS = {
    "romantic": (
        "love", "romantic", "ishq", "pyaar", "prem",
    ),
    "sad": (
        "sad", "heartbreak", "broken", "bewafa", "alone",
    ),
    "happy": (
        "happy", "celebration", "joy", "smile",
    ),
    "party": (
        "party", "dance", "club", "dj", "remix",
    ),
    "chill": (
        "chill", "lofi", "lo-fi", "relax", "acoustic",
    ),
    "workout": (
        "workout", "gym", "motivation", "energetic",
    ),
    "bhajan": (
        "bhajan", "bhakti", "devotional", "krishna", "shiv",
    ),
    "retro": (
        "retro", "classic", "old songs", "90s", "80s",
    ),
    "rap": (
        "rap", "hip hop", "hip-hop", "freestyle",
    ),
    "acoustic": ("acoustic", "unplugged"),
    "funk": ("funk",),
    "phonk": ("phonk",),
}


def _matches_mood(
    chat_id: int,
    track: dict,
) -> bool:

    mood = get_autoplay_mood(chat_id)

    if mood == "any":
        return True

    title = str(track.get("title") or "").lower()

    keywords = _MOOD_WORDS.get(mood, (mood,))

    return any(word in title for word in keywords)


# ============================================================
# RELATED SONGS
# ============================================================

async def _fetch_related(
    chat_id: int,
    seed: dict,
) -> List[dict]:

    tracks = await _api_request(
        seed,
        language="auto",
    )

    candidates = _parse_tracks(
        chat_id,
        seed,
        tracks,
    )

    return [
        track for track in candidates
        if _matches_mood(chat_id, track)
    ]


# ============================================================
# SAME CATEGORY + SAME LANGUAGE FALLBACK
# ============================================================

async def _fetch_category_fallback(
    chat_id: int,
    seed: dict,
) -> List[dict]:

    profile = _track_profile(seed, chat_id)

    language = profile["language"]
    category = profile["category"]

    tracks = await _api_request(
        seed,
        language=language,
    )

    candidates = _parse_tracks(
        chat_id,
        seed,
        tracks,
    )

    result = []

    for candidate in candidates:

        candidate_profile = _track_profile(
            candidate,
            chat_id,
        )

        if candidate_profile["language"] != language:
            continue

        if candidate_profile["category"] != category:
            continue

        if not _matches_mood(chat_id, candidate):
            continue

        result.append(candidate)

    return result


# ============================================================
# FETCH RECOMMENDATIONS
# ============================================================

async def fetch_candidates(
    chat_id: int,
    seed: dict,
) -> List[dict]:

    if not is_autoplay(chat_id):
        return []

    if not _seed_id(seed):
        return []

    # First priority: related songs.
    related = await _fetch_related(
        chat_id,
        seed,
    )

    if related:
        return related

    if not is_autoplay(chat_id):
        return []

    # Second priority: same category + same language.
    return await _fetch_category_fallback(
        chat_id,
        seed,
    )


# ============================================================
# BACKGROUND BUFFER
# ============================================================

async def _fill_buffer(
    chat_id: int,
    seed: dict,
) -> None:

    from ShizuMusic.utils.youtube import schedule_queue_download

    candidates = await fetch_candidates(
        chat_id,
        seed,
    )

    if not is_autoplay(chat_id):
        return

    buffer = _buffer.setdefault(chat_id, [])

    for candidate in candidates:

        if len(buffer) >= AUTOPLAY_BUFFER_SIZE:
            break

        video_id = candidate["id"]

        if _is_dup(
            chat_id,
            video_id,
            candidate["title"],
        ):
            continue

        buffer.append(candidate)

        try:
            schedule_queue_download({
                "url": video_id,
            })

        except Exception as error:
            logger.warning(
                "[AutoPlay] Download scheduling failed: %s",
                error,
            )


def _start_fill(
    chat_id: int,
    seed: dict,
) -> Optional[asyncio.Task]:

    existing = _tasks.get(chat_id)

    if existing and not existing.done():
        return existing

    task = asyncio.create_task(
        _fill_buffer(chat_id, seed)
    )

    _tasks[chat_id] = task

    def cleanup(finished, cid=chat_id):

        if _tasks.get(cid) is finished:
            _tasks.pop(cid, None)

        if not finished.cancelled():
            try:
                error = finished.exception()

                if error:
                    logger.error(
                        "[AutoPlay] Prefetch error: %s",
                        error,
                    )

            except Exception:
                pass

    task.add_done_callback(cleanup)

    return task


def schedule_prefetch(
    chat_id: int,
    track: Optional[dict],
) -> None:

    if not isinstance(track, dict):
        return

    if not is_autoplay(chat_id):
        return

    video_id = _seed_id(track)

    if not video_id:
        return

    remember(chat_id, track)

    requester = str(
        track.get("requester") or ""
    )

    if (
        requester != AUTOPLAY_TAG
        and _seeds.get(chat_id) != video_id
    ):
        reset_autoplay_state(chat_id)
        _seeds[chat_id] = video_id

    elif chat_id not in _seeds:
        _seeds[chat_id] = video_id

    if len(_buffer.get(chat_id, [])) < AUTOPLAY_BUFFER_SIZE:
        _start_fill(chat_id, track)


# ============================================================
# SELECT NEXT SONG
# ============================================================

def _pop_valid(chat_id: int) -> Optional[dict]:

    buffer = _buffer.setdefault(chat_id, [])

    while buffer:

        candidate = buffer.pop(0)

        if not isinstance(candidate, dict):
            continue

        video_id = candidate.get("id")

        if not _valid_video_id(video_id):
            continue

        if _is_dup(
            chat_id,
            video_id,
            candidate.get("title", ""),
        ):
            continue

        return candidate

    return None


# ============================================================
# AUTOPLAY NEXT
# ============================================================

async def autoplay_next(
    chat_id: int,
    last_track: Optional[dict],
) -> bool:

    if not isinstance(last_track, dict):
        return False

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

        candidate = _pop_valid(chat_id)

        if not candidate:

            task = _start_fill(
                chat_id,
                last_track,
            )

            deadline = (
                asyncio.get_running_loop().time()
                + FETCH_TIMEOUT
            )

            while (
                task
                and not task.done()
                and not _buffer.get(chat_id)
                and asyncio.get_running_loop().time() < deadline
            ):

                if not is_autoplay(chat_id):
                    return False

                if get_queue(chat_id):
                    return True

                await asyncio.sleep(0.25)

            candidate = _pop_valid(chat_id)

        if not candidate:
            return False

        if not is_autoplay(chat_id):
            return False

        # Check manual queue again before insertion.
        if get_queue(chat_id):
            _buffer.setdefault(chat_id, []).insert(
                0,
                candidate,
            )
            return True

        video_id = candidate["id"]

        queue_item = {
            "url": f"https://www.youtube.com/watch?v={video_id}",
            "title": candidate["title"],
            "duration": candidate["duration_min"],
            "duration_seconds": candidate["duration_sec"],
            "requester": AUTOPLAY_TAG,
            "requester_id": last_track.get("requester_id") or 0,
            "thumbnail": f"https://i.ytimg.com/vi/{video_id}/hqdefault.jpg",
            "vidid": video_id,
        }

        try:
            add_to_queue(
                chat_id,
                queue_item,
            )

        except Exception as error:

            _buffer.setdefault(chat_id, []).insert(
                0,
                candidate,
            )

            logger.error(
                "[AutoPlay] Queue insertion failed: %s",
                error,
            )

            return False

        remember(
            chat_id,
            queue_item,
        )

        logger.info(
            "[AutoPlay] Added: %s",
            candidate["title"],
        )

        _start_fill(
            chat_id,
            queue_item,
        )

        return True


# ============================================================
# END OF SHIZUMUSIC AUTOPLAY
# ============================================================

