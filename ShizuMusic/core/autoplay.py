"""
SHIZUMUSIC
(c) 2026 BAD MUNDA
Developed with love by Bad Munda.
Do not remove or alter the original credits.
Copyright (c) 2026 Bad Munda. All rights reserved.
"""

import asyncio
import logging
import re
import unicodedata
from collections import deque
from difflib import SequenceMatcher
from typing import Dict, List, Optional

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


# ============================================================
# CONFIGURATION
# ============================================================

AUTOPLAY_TAG = "🔁 AutoPlay"

AUTOPLAY_BUFFER_SIZE = 5
HISTORY_SIZE = 500

FETCH_TIMEOUT = 35
API_REQUEST_TIMEOUT = 20
API_MAX_RETRIES = 3
API_RETRY_DELAY = 1

API_RETRYABLE = (408, 425, 429, 500, 502, 503, 504)
SEARCH_LIMIT = 20

_YT_ID = re.compile(r"^[A-Za-z0-9_-]{11}$")


# ============================================================
# RUNTIME STATE
# ============================================================

_enabled: Dict[int, bool] = {}
_buffer: Dict[int, List[dict]] = {}
_history: Dict[int, deque] = {}

_played_ids: Dict[int, set] = {}
_played_titles: Dict[int, set] = {}

_tasks: Dict[int, asyncio.Task] = {}
_locks: Dict[int, asyncio.Lock] = {}
_seeds: Dict[int, Optional[str]] = {}

# IDs/titles currently being inserted into the autoplay buffer.
# This prevents two overlapping fetch operations from reserving
# the same song at the same time.
_reserved_ids: Dict[int, set] = {}
_reserved_titles: Dict[int, set] = {}


# ============================================================
# SONG TYPE / GENRE / MOOD MARKERS
# ============================================================

TYPE_MARKERS = {
    "slowed_reverb": (
        "slowed reverb",
        "slowed + reverb",
        "slowed and reverb",
        "slowed version",
        "slowed",
        "reverb version",
    ),
    "sped_up": (
        "sped up",
        "speed up",
        "speed-up",
        "nightcore",
    ),
    "mashup": (
        "mashup",
        "mash up",
        "mash-up",
        "medley",
    ),
    "remix": (
        "remix",
        "remixed",
        "dj mix",
        "club mix",
        "extended mix",
    ),
    "lofi": (
        "lofi",
        "lo-fi",
        "lo fi",
    ),
    "acoustic": (
        "acoustic",
        "unplugged",
    ),
    "cover": (
        "cover",
        "covered by",
    ),
    "live": (
        "live performance",
        "concert",
        "live",
    ),
}


GENRE_MARKERS = {
    "indie pop": ("indie pop", "indie-pop"),
    "hip hop": ("hip hop", "hip-hop", "rap"),
    "rock": ("alternative rock", "rock", "metal"),
    "punjabi": ("punjabi", "bhangra"),
    "bollywood": ("bollywood", "hindi film"),
    "devotional": (
        "bhajan",
        "aarti",
        "devotional",
        "mantra",
        "kirtan",
    ),
    "classical": (
        "classical",
        "instrumental",
        "sitar",
        "raga",
    ),
    "electronic": (
        "edm",
        "electronic",
        "house",
        "techno",
        "trance",
    ),
    "pop": (
        "dance pop",
        "synth pop",
        "pop",
    ),
}


MOOD_MARKERS = {
    "sad": (
        "sad",
        "heartbreak",
        "broken heart",
        "emotional",
        "bewafa",
    ),
    "romantic": (
        "romantic",
        "love song",
        "love songs",
        "ishq",
        "pyaar",
    ),
    "relaxing": (
        "relaxing",
        "relax",
        "calm",
        "peaceful",
        "sleep",
        "ambient",
    ),
    "chill": (
        "chill",
        "lofi",
        "lo-fi",
        "mellow",
        "vibe",
    ),
    "party": (
        "party",
        "dance",
        "club",
        "energetic",
        "banger",
    ),
    "happy": (
        "happy",
        "feel good",
        "upbeat",
    ),
    "workout": (
        "workout",
        "gym",
        "motivation",
        "motivational",
    ),
}


LANGUAGE_MARKERS = {
    "bengali": ("bengali", "bangla", "বাংলা"),
    "punjabi": ("punjabi", "ਪੰਜਾਬੀ"),
    "hindi": ("hindi", "bollywood", "हिंदी"),
    "tamil": ("tamil", "தமிழ்"),
    "telugu": ("telugu", "తెలుగు"),
    "marathi": ("marathi", "मराठी"),
    "gujarati": ("gujarati", "ગુજરાતી"),
    "urdu": ("urdu", "اردو"),
    "english": ("english",),
    "korean": ("korean", "한국어"),
    "japanese": ("japanese", "日本語"),
    "spanish": ("spanish", "español"),
    "arabic": ("arabic", "العربية"),
}


AUTOPLAY_LANGS = (
    "auto hindi english punjabi brazilian russian korean japanese "
    "spanish arabic turkish tamil telugu bengali marathi gujarati "
    "bhojpuri haryanvi urdu french chinese"
).split()


AUTOPLAY_MOODS = (
    "any romantic sad happy party chill workout bhajan retro rap "
    "acoustic funk phonk"
).split()


# ============================================================
# BASIC AUTOPLAY SETTINGS
# ============================================================

def is_autoplay(chat_id: int) -> bool:
    mode = _enabled.get(chat_id)

    if mode is None:
        mode = bool(_db_get_enabled(chat_id))
        _enabled[chat_id] = mode

    return mode


def get_autoplay_lang(chat_id: int) -> str:
    saved = _db_get_lang(chat_id)
    return str(saved or "auto").strip().lower()


def set_autoplay_lang(chat_id: int, lang: str) -> None:
    lang = str(lang or "auto").strip().lower()

    if lang not in AUTOPLAY_LANGS:
        lang = "auto"

    _db_set_lang(chat_id, lang)
    reset_autoplay_state(chat_id)


def get_autoplay_mood(chat_id: int) -> str:
    return str(_db_get_mood(chat_id) or "any").strip().lower()


def set_autoplay_mood(chat_id: int, mood: str) -> None:
    mood = str(mood or "any").strip().lower()

    if mood not in AUTOPLAY_MOODS:
        mood = "any"

    _db_set_mood(chat_id, mood)
    reset_autoplay_state(chat_id)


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


def reset_autoplay_state(chat_id: int) -> None:
    """
    Clear pending recommendations and reservations.

    Played history is intentionally retained so changing mood/language
    does not allow already-played songs to repeat in the same session.
    """

    _seeds.pop(chat_id, None)
    _buffer.pop(chat_id, None)

    _reserved_ids.pop(chat_id, None)
    _reserved_titles.pop(chat_id, None)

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


# ============================================================
# VIDEO ID / DURATION HELPERS
# ============================================================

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

    if isinstance(vid, str) and _YT_ID.fullmatch(vid):
        return vid

    return None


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

    if hours:
        return f"{hours}:{minutes:02d}:{secs:02d}"

    return f"{minutes}:{secs:02d}"


def _candidate(
    vid,
    title,
    duration,
    channel="",
) -> Optional[dict]:

    if not isinstance(vid, str):
        return None

    if not _YT_ID.fullmatch(vid):
        return None

    if not title:
        return None

    seconds = _to_seconds(duration)

    if isinstance(channel, dict):
        channel = channel.get("name") or ""

    return {
        "id": vid,
        "title": str(title).strip(),
        "duration_sec": seconds,
        "duration_min": (
            _fmt_duration(seconds)
            if seconds
            else "0:00"
        ),
        "channel": str(channel or "").strip(),
    }


# ============================================================
# TEXT NORMALIZATION
# ============================================================

def _normalise_text(value: str) -> str:
    value = unicodedata.normalize("NFKC", str(value or ""))
    value = value.lower()

    value = re.sub(
        r"[^\w\s]",
        " ",
        value,
        flags=re.UNICODE,
    )

    return re.sub(r"\s+", " ", value).strip()


def _title_key(title: str) -> str:
    """
    Build a stable title key.

    Removes common YouTube upload labels so these can be treated as
    the same song:
      - Official Audio / Official Video
      - Lyrics / Lyric Video
      - HD / 4K / Visualizer
      - Slowed / Sped Up / Nightcore
      - Reverb / Remix / Live Version

    The original title is still kept for display.
    """

    title = _normalise_text(title)

    # Remove bracketed upload labels.
    title = re.sub(
        r"\b("
        r"official|"
        r"audio|"
        r"video|"
        r"music video|"
        r"official music video|"
        r"official audio|"
        r"official video|"
        r"lyrics|"
        r"lyric video|"
        r"lyrics video|"
        r"visualizer|"
        r"visualiser|"
        r"4k|"
        r"hd|"
        r"full song|"
        r"full video|"
        r"slowed|"
        r"slowed reverb|"
        r"sped up|"
        r"speed up|"
        r"nightcore|"
        r"reverb|"
        r"remix|"
        r"remastered|"
        r"cover|"
        r"live version|"
        r"live performance"
        r"\b",
        " ",
        title,
    )

    # Remove common filler words.
    title = re.sub(
        r"\b("
        r"new song|"
        r"latest song|"
        r"original song|"
        r"original soundtrack|"
        r"ost|"
        r"song|"
        r"track"
        r")\b",
        " ",
        title,
    )

    return re.sub(r"\s+", " ", title).strip()


def _title_similarity(first: str, second: str) -> float:
    if not first or not second:
        return 0.0

    if first == second:
        return 1.0

    direct = SequenceMatcher(
        None,
        first,
        second,
    ).ratio()

    first_words = set(first.split())
    second_words = set(second.split())

    if not first_words or not second_words:
        return direct

    overlap = (
        len(first_words & second_words)
        / max(len(first_words), len(second_words))
    )

    # Both title order and word overlap are considered.
    return max(direct, overlap)


def _title_is_duplicate(
    title_key: str,
    previous: set,
) -> bool:

    if not title_key:
        return False

    if title_key in previous:
        return True

    # Very short titles are not fuzzy-matched because that can
    # incorrectly block unrelated songs.
    if len(title_key) < 12:
        return False

    for old in previous:
        if len(old) < 12:
            continue

        if _title_similarity(title_key, old) >= 0.91:
            return True

    return False

# ============================================================
# SONG PROFILE DETECTION
# ============================================================

def _classify_track(track: Optional[dict]) -> dict:
    if not isinstance(track, dict):
        return {
            "type": None,
            "genre": None,
            "mood": None,
        }

    text_value = _normalise_text(
        f"{track.get('title', '')} "
        f"{track.get('channel', '')} "
        f"{track.get('artist', '')} "
        f"{track.get('tags', '')}"
    )

    profile = {
        "type": None,
        "genre": None,
        "mood": None,
    }

    for kind, markers in TYPE_MARKERS.items():
        if any(marker in text_value for marker in markers):
            profile["type"] = kind
            break

    for genre, markers in GENRE_MARKERS.items():
        if any(marker in text_value for marker in markers):
            profile["genre"] = genre
            break

    for mood, markers in MOOD_MARKERS.items():
        if any(marker in text_value for marker in markers):
            profile["mood"] = mood
            break

    return profile


def _detect_language(track: Optional[dict]) -> Optional[str]:
    if not isinstance(track, dict):
        return None

    raw = " ".join(
        str(track.get(key) or "")
        for key in (
            "language",
            "lang",
            "title",
            "channel",
            "artist",
            "tags",
        )
    )

    lowered = raw.lower()

    for language, markers in LANGUAGE_MARKERS.items():
        if any(marker in lowered for marker in markers):
            return language

    # Script-based detection.
    if re.search(r"[\u0980-\u09ff]", raw):
        return "bengali"

    if re.search(r"[\u0b80-\u0bff]", raw):
        return "tamil"

    if re.search(r"[\u0c00-\u0c7f]", raw):
        return "telugu"

    if re.search(r"[\u0a00-\u0a7f]", raw):
        return "punjabi"

    if re.search(r"[\u0900-\u097f]", raw):
        return "hindi"

    return None


def _effective_language(chat_id: int, seed: dict) -> str:
    selected = get_autoplay_lang(chat_id)

    if selected not in ("", "auto", "any"):
        return selected

    # Auto mode follows the currently playing song.
    # Hindi is used only when detection is not possible.
    return _detect_language(seed) or "hindi"


def _profile_query(seed: dict, saved_mood: str) -> str:
    profile = _classify_track(seed)

    parts = []

    if profile["type"]:
        parts.append(profile["type"].replace("_", " "))

    if profile["genre"]:
        parts.append(profile["genre"])

    if profile["mood"]:
        parts.append(profile["mood"])
    elif saved_mood and saved_mood != "any":
        parts.append(saved_mood)

    return " ".join(parts) or "similar vibe"


# ============================================================
# SEARCH QUERY BUILDER
# ============================================================

def _build_search_queries(
    chat_id: int,
    seed: dict,
) -> List[str]:

    language = _effective_language(chat_id, seed)
    mood = get_autoplay_mood(chat_id)

    profile_text = _profile_query(seed, mood)

    title = str(seed.get("title") or "").strip()

    artist = str(
        seed.get("channel")
        or seed.get("artist")
        or ""
    ).strip()

    queries = []

    # Priority 1: Current song / artist related recommendations.
    if title and artist:
        queries.append(
            f"{title} {artist} similar songs"
        )
    elif title:
        queries.append(
            f"songs similar to {title}"
        )

    # Priority 2: Same artist + mood / genre + language.
    if artist:
        queries.append(
            f"{artist} {profile_text} {language} songs"
        )

    # Priority 3: Mood / genre based fallback.
    queries.append(
        f"{profile_text} {language} songs"
    )

    queries.append(
        f"{language} {profile_text} music"
    )

    # Preserve order while removing duplicate queries.
    unique = []
    seen = set()

    for query in queries:
        query = re.sub(r"\s+", " ", query).strip()
        key = query.lower()

        if query and key not in seen:
            seen.add(key)
            unique.append(query)

    return unique[:4]


# ============================================================
# PLAYED HISTORY
# ============================================================

def remember(
    chat_id: int,
    track: Optional[dict],
) -> None:

    if not isinstance(track, dict):
        return

    vid = _seed_id(track)

    title = str(
        track.get("title") or ""
    ).strip()

    if not vid and not title:
        return

    if vid:
        _played_ids.setdefault(
            chat_id,
            set(),
        ).add(vid)

    key = _title_key(title)

    if key:
        _played_titles.setdefault(
            chat_id,
            set(),
        ).add(key)

    history = _history.setdefault(
        chat_id,
        deque(maxlen=HISTORY_SIZE),
    )

    last_vid = None

    if history:
        last_vid = history[-1].get("vidid")

    if last_vid != vid:
        history.append({
            "vidid": vid,
            "title": title,
        })


def _queue_has_duplicate(
    chat_id: int,
    vid: str,
    title: str,
) -> bool:

    key = _title_key(title)

    for queued in get_queue(chat_id) or []:
        if not isinstance(queued, dict):
            continue

        queued_id = _seed_id(queued)

        if queued_id and queued_id == vid:
            return True

        queued_key = _title_key(
            queued.get("title") or ""
        )

        if key and queued_key:
            if _title_is_duplicate(
                key,
                {queued_key},
            ):
                return True

    return False


def _is_dup(
    chat_id: int,
    vid: str,
    title: str = "",
) -> bool:

    if not vid or not _YT_ID.fullmatch(vid):
        return True

    if vid in _played_ids.get(chat_id, set()):
        return True

    key = _title_key(title)

    if _title_is_duplicate(
        key,
        _played_titles.get(chat_id, set()),
    ):
        return True

    if _queue_has_duplicate(
        chat_id,
        vid,
        title,
    ):
        return True

    return False


# ============================================================
# API HELPERS
# ============================================================

def _api_root() -> str:
    base = str(
        getattr(config, "AUTOPLAY_API_URL", "") or ""
    ).strip().rstrip("/")

    if base.lower().endswith("/api"):
        base = base[:-4].rstrip("/")

    return base


def _extract_results(data) -> list:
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
    base: str,
    api_key: str,
    query: str,
) -> list:

    params = {
        "q": query,
        "limit": SEARCH_LIMIT,
        "api_key": api_key,
    }

    for attempt in range(
        1,
        API_MAX_RETRIES + 1,
    ):
        try:
            async with client.get(
                f"{base}/search",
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


# ============================================================
# RECOMMENDATION MATCHING
# ============================================================

def _profile_score(
    candidate: dict,
    seed_profile: dict,
) -> int:

    found = _classify_track(candidate)
    score = 0

    # Matching mood is the strongest signal.
    if (
        seed_profile.get("mood")
        and found.get("mood") == seed_profile["mood"]
    ):
        score += 5

    # Genre is also important.
    if (
        seed_profile.get("genre")
        and found.get("genre") == seed_profile["genre"]
    ):
        score += 4

    # Match song type when known.
    if (
        seed_profile.get("type")
        and found.get("type") == seed_profile["type"]
    ):
        score += 2

    return score


def _matches_profile(
    candidate: dict,
    seed_profile: dict,
) -> bool:

    found = _classify_track(candidate)

    # Do not reject every unknown result.
    # Search ranking will prioritize known matching profiles.
    known_wanted = any(
        seed_profile.get(key)
        for key in ("type", "genre", "mood")
    )

    known_match = any(
        seed_profile.get(key)
        and found.get(key) == seed_profile.get(key)
        for key in ("type", "genre", "mood")
    )

    return not known_wanted or known_match or not any(
        found.get(key)
        for key in ("type", "genre", "mood")
    )


# ============================================================
# BUFFER / RESERVATION DUPLICATE CHECKS
# ============================================================

def _buffer_has_duplicate(
    chat_id: int,
    vid: str,
    title: str,
) -> bool:

    key = _title_key(title)

    for item in _buffer.get(chat_id, []):
        if not isinstance(item, dict):
            continue

        if item.get("id") == vid:
            return True

        old_key = _title_key(
            item.get("title") or ""
        )

        if key and old_key and _title_is_duplicate(
            key,
            {old_key},
        ):
            return True

    return False


def _reserved_has_duplicate(
    chat_id: int,
    vid: str,
    title: str,
) -> bool:

    if vid in _reserved_ids.get(chat_id, set()):
        return True

    key = _title_key(title)

    return _title_is_duplicate(
        key,
        _reserved_titles.get(chat_id, set()),
    )


def _reserve_candidate(
    chat_id: int,
    candidate: dict,
) -> bool:

    vid = candidate["id"]
    key = _title_key(candidate["title"])

    if _is_dup(
        chat_id,
        vid,
        candidate["title"],
    ):
        return False

    if _buffer_has_duplicate(
        chat_id,
        vid,
        candidate["title"],
    ):
        return False

    if _reserved_has_duplicate(
        chat_id,
        vid,
        candidate["title"],
    ):
        return False

    _reserved_ids.setdefault(
        chat_id,
        set(),
    ).add(vid)

    if key:
        _reserved_titles.setdefault(
            chat_id,
            set(),
        ).add(key)

    return True


def _release_candidate(
    chat_id: int,
    candidate: dict,
) -> None:

    vid = candidate.get("id")
    key = _title_key(
        candidate.get("title") or ""
    )

    _reserved_ids.setdefault(
        chat_id,
        set(),
    ).discard(vid)

    if key:
        _reserved_titles.setdefault(
            chat_id,
            set(),
        ).discard(key)


# ============================================================
# SEARCH RESULT PARSER
# ============================================================

def _parse_search_results(
    chat_id: int,
    raw_results: list,
    seed_id: str,
    seed_profile: dict,
) -> List[dict]:

    found = []
    local_ids = set()
    local_titles = set()

    max_duration = getattr(
        config,
        "MAX_DURATION_SECONDS",
        None,
    )

    for raw in raw_results:
        if not isinstance(raw, dict):
            continue

        candidate = _candidate(
            raw.get("id")
            or raw.get("video_id")
            or raw.get("vidid"),

            raw.get("title"),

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
        title = candidate["title"]
        seconds = candidate["duration_sec"]

        if vid == seed_id:
            continue

        if vid in local_ids:
            continue

        if seconds and max_duration:
            if seconds > max_duration:
                continue

        if _is_dup(
            chat_id,
            vid,
            title,
        ):
            continue

        key = _title_key(title)

        if _title_is_duplicate(
            key,
            local_titles,
        ):
            continue

        if _buffer_has_duplicate(
            chat_id,
            vid,
            title,
        ):
            continue

        if _reserved_has_duplicate(
            chat_id,
            vid,
            title,
        ):
            continue

        candidate["_profile_score"] = _profile_score(
            candidate,
            seed_profile,
        )

        local_ids.add(vid)

        if key:
            local_titles.add(key)

        found.append(candidate)

    # Matching mood / genre candidates come first.
    found.sort(
        key=lambda item: item.get(
            "_profile_score",
            0,
        ),
        reverse=True,
    )

    return found



# ============================================================
# FETCH RECOMMENDATIONS
# ============================================================

async def fetch_candidates(
    chat_id: int,
    seed: dict,
) -> List[dict]:

    base = _api_root()

    api_key = str(
        getattr(config, "AUTOPLAY_API_KEY", "") or ""
    ).strip()

    if not base or not api_key:
        logger.error(
            "[AutoPlay] AUTOPLAY_API_URL or AUTOPLAY_API_KEY is missing."
        )
        return []

    seed_id = _seed_id(seed)

    if not seed_id:
        logger.warning(
            "[AutoPlay] Current track has no valid YouTube video ID."
        )
        return []

    seed_profile = _classify_track(seed)
    queries = _build_search_queries(chat_id, seed)

    timeout = aiohttp.ClientTimeout(
        total=API_REQUEST_TIMEOUT
    )

    candidates = []
    seen_ids = set()
    seen_titles = set()

    try:
        async with aiohttp.ClientSession(
            timeout=timeout
        ) as client:

            # Query order is intentional:
            # 1. Related to currently playing song.
            # 2. Same artist and musical profile.
            # 3. Same mood / genre and language.
            for query_index, query in enumerate(queries):

                raw_results = await _search(
                    client,
                    base,
                    api_key,
                    query,
                )

                parsed = _parse_search_results(
                    chat_id,
                    raw_results,
                    seed_id,
                    seed_profile,
                )

                for candidate in parsed:
                    vid = candidate["id"]
                    title_key = _title_key(
                        candidate["title"]
                    )

                    if vid in seen_ids:
                        continue

                    if _title_is_duplicate(
                        title_key,
                        seen_titles,
                    ):
                        continue

                    # Lower query index means higher priority.
                    candidate["_query_priority"] = query_index

                    seen_ids.add(vid)

                    if title_key:
                        seen_titles.add(title_key)

                    candidates.append(candidate)

                # Do not stop after the first query.
                # Later queries can provide better mood/genre matches.

    except asyncio.CancelledError:
        raise

    except Exception:
        logger.exception(
            "[AutoPlay] Recommendation search failed."
        )
        return []

    # Related-song query priority comes first.
    # Profile score is used within the same query priority.
    candidates.sort(
        key=lambda item: (
            item.get("_query_priority", 99),
            -item.get("_profile_score", 0),
        )
    )

    language = _effective_language(
        chat_id,
        seed,
    )

    logger.info(
        "[AutoPlay] profile type=%s genre=%s mood=%s language=%s candidates=%s",
        seed_profile.get("type") or "unknown",
        seed_profile.get("genre") or "unknown",
        seed_profile.get("mood") or "unknown",
        language,
        len(candidates),
    )

    return candidates[:AUTOPLAY_BUFFER_SIZE]


# ============================================================
# BUFFER FILL
# ============================================================

async def _fill_buffer(
    chat_id: int,
    seed: dict,
) -> None:

    from ShizuMusic.utils.youtube import schedule_queue_download

    if not isinstance(seed, dict):
        return

    if not is_autoplay(chat_id):
        return

    seed_id = _seed_id(seed)

    if not seed_id:
        return

    try:
        candidates = await asyncio.wait_for(
            fetch_candidates(chat_id, seed),
            timeout=FETCH_TIMEOUT,
        )

    except asyncio.CancelledError:
        raise

    except asyncio.TimeoutError:
        logger.warning(
            "[AutoPlay] Candidate fetch timed out for chat %s.",
            chat_id,
        )
        return

    except Exception:
        logger.exception(
            "[AutoPlay] Candidate fetch failed."
        )
        return

    if not is_autoplay(chat_id):
        return

    lock = _locks.setdefault(
        chat_id,
        asyncio.Lock(),
    )

    added = []

    # All buffer modifications happen under the same per-chat lock.
    async with lock:

        if not is_autoplay(chat_id):
            return

        # Ignore results from an old seed.
        current_seed = _seeds.get(chat_id)

        if current_seed and current_seed != seed_id:
            logger.info(
                "[AutoPlay] Ignoring stale results for chat %s.",
                chat_id,
            )
            return

        buffer = _buffer.setdefault(
            chat_id,
            [],
        )

        for candidate in candidates:

            if len(buffer) >= AUTOPLAY_BUFFER_SIZE:
                break

            vid = candidate.get("id")
            title = candidate.get("title") or ""

            if not vid or not title:
                continue

            # Recheck everything after the API request.
            # Queue/history may have changed while the request ran.
            if _is_dup(
                chat_id,
                vid,
                title,
            ):
                continue

            if _buffer_has_duplicate(
                chat_id,
                vid,
                title,
            ):
                continue

            # Reserve and append atomically under this lock.
            if not _reserve_candidate(
                chat_id,
                candidate,
            ):
                continue

            clean_candidate = {
                "id": candidate["id"],
                "title": candidate["title"],
                "duration_sec": candidate["duration_sec"],
                "duration_min": candidate["duration_min"],
                "channel": candidate.get("channel", ""),
            }

            buffer.append(clean_candidate)
            added.append(clean_candidate)

            # The reservation is no longer needed after insertion.
            _release_candidate(
                chat_id,
                candidate,
            )

    # Schedule downloads outside the lock.
    for candidate in added:
        try:
            schedule_queue_download({
                "url": candidate["id"]
            })

        except Exception as exc:
            logger.warning(
                "[AutoPlay] Download prefetch scheduling failed: %s",
                exc,
            )

    logger.info(
        "[AutoPlay] Added %s unique recommendations for chat %s. Buffer=%s",
        len(added),
        chat_id,
        len(_buffer.get(chat_id, [])),
    )


# ============================================================
# BACKGROUND TASK MANAGEMENT
# ============================================================

def _start_fill(
    chat_id: int,
    seed: dict,
) -> asyncio.Task:

    task = _tasks.get(chat_id)

    if task and not task.done():
        return task

    task = asyncio.create_task(
        _fill_buffer(chat_id, seed)
    )

    _tasks[chat_id] = task

    def cleanup(
        done_task,
        cid=chat_id,
    ):

        if _tasks.get(cid) is done_task:
            _tasks.pop(cid, None)

        if done_task.cancelled():
            return

        try:
            error = done_task.exception()

            if error:
                logger.error(
                    "[AutoPlay] Background task failed: %s",
                    error,
                )

        except Exception:
            logger.exception(
                "[AutoPlay] Task cleanup failed."
            )

    task.add_done_callback(cleanup)

    return task


# ============================================================
# PREFETCH SCHEDULER
# ============================================================

def schedule_prefetch(
    chat_id: int,
    track: Optional[dict],
) -> None:

    try:
        if not isinstance(track, dict):
            return

        if not is_autoplay(chat_id):
            return

        current_id = _seed_id(track)

        if not current_id:
            return

        is_autoplay_track = (
            str(track.get("requester") or "")
            == AUTOPLAY_TAG
        )

        # A new user-selected song becomes the new recommendation seed.
        if (
            not is_autoplay_track
            and _seeds.get(chat_id) != current_id
        ):

            reset_autoplay_state(chat_id)
            _seeds[chat_id] = current_id

        # Keep the existing seed for autoplay-generated tracks.
        if not _seeds.get(chat_id):
            _seeds[chat_id] = current_id

        if (
            len(_buffer.get(chat_id, []))
            < AUTOPLAY_BUFFER_SIZE
        ):
            _start_fill(
                chat_id,
                track,
            )

    except Exception:
        logger.exception(
            "[AutoPlay] Prefetch scheduling failed."
        )


# ============================================================
# POP NEXT VALID RECOMMENDATION
# ============================================================

def _pop_valid(
    chat_id: int,
) -> Optional[dict]:

    buffer = _buffer.get(chat_id) or []

    if not buffer:
        return None

    try:
        from ShizuMusic.utils.youtube import _cached

    except Exception:
        _cached = None

    index = 0

    while index < len(buffer):

        candidate = buffer[index]

        if not isinstance(candidate, dict):
            buffer.pop(index)
            continue

        vid = candidate.get("id")
        title = candidate.get("title") or ""

        # Check played history and the user's current queue again.
        if _is_dup(
            chat_id,
            vid,
            title,
        ):
            buffer.pop(index)
            continue

        # Also check for another copy in the remaining buffer.
        duplicate_found = False

        for other_index, other in enumerate(buffer):
            if other_index == index:
                continue

            if not isinstance(other, dict):
                continue

            if other.get("id") == vid:
                duplicate_found = True
                break

            other_key = _title_key(
                other.get("title") or ""
            )

            current_key = _title_key(title)

            if (
                current_key
                and other_key
                and _title_is_duplicate(
                    current_key,
                    {other_key},
                )
            ):
                duplicate_found = True
                break

        if duplicate_found:
            buffer.pop(index)
            continue

        # Prefer a cached recommendation.
        if _cached is not None:
            try:
                if _cached(vid, False):
                    return buffer.pop(index)

            except Exception:
                # Cache inspection failure should not block playback.
                return buffer.pop(index)

        index += 1

    # If nothing is cached, use the first valid candidate.
    # This avoids autoplay getting stuck just because prefetch
    # has not finished downloading a recommendation.
    while buffer:

        candidate = buffer.pop(0)

        if not isinstance(candidate, dict):
            continue

        if _is_dup(
            chat_id,
            candidate.get("id"),
            candidate.get("title") or "",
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

    try:
        if not isinstance(last_track, dict):
            return False

        if not is_autoplay(chat_id):
            return False

        lock = _locks.setdefault(
            chat_id,
            asyncio.Lock(),
        )

        async with lock:

            if not is_autoplay(chat_id):
                return False

            # Mark the track that just finished as played.
            remember(
                chat_id,
                last_track,
            )

            # User-added songs always have priority.
            # Never insert an autoplay recommendation ahead of them.
            if get_queue(chat_id):
                return True

            item = _pop_valid(chat_id)

            # No ready recommendation? Start / wait for a fetch.
            if not item:

                task = _start_fill(
                    chat_id,
                    last_track,
                )

                deadline = (
                    asyncio.get_running_loop().time()
                    + FETCH_TIMEOUT
                )

                while (
                    not _buffer.get(chat_id)
                    and not task.done()
                    and asyncio.get_running_loop().time() < deadline
                ):

                    # User queue gets priority even while fetching.
                    if get_queue(chat_id):
                        return True

                    await asyncio.sleep(0.2)

                item = _pop_valid(chat_id)

            # Check the user queue one more time immediately before
            # adding an autoplay item.
            if get_queue(chat_id):
                return True

            if not item:
                logger.info(
                    "[AutoPlay] No valid recommendation for chat %s.",
                    chat_id,
                )
                return False

            if not is_autoplay(chat_id):
                return False

            # Final duplicate check before queue insertion.
            if _is_dup(
                chat_id,
                item["id"],
                item["title"],
            ):
                logger.warning(
                    "[AutoPlay] Blocked duplicate at insertion: %s",
                    item["title"],
                )
                return False

            # User-added queue items are checked above.
            # Keep the project's existing queue item structure.
            add_to_queue(
                chat_id,
                {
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
                },
            )

            logger.info(
                "[AutoPlay] Queued: %s (%s)",
                item["title"],
                item["id"],
            )

            # Refill the buffer in the background.
            if (
                len(_buffer.get(chat_id, []))
                < AUTOPLAY_BUFFER_SIZE
            ):

                _start_fill(
                    chat_id,
                    last_track,
                )

            return True

    except asyncio.CancelledError:
        raise

    except Exception:
        logger.exception(
            "[AutoPlay] autoplay_next failed."
        )
        return False
