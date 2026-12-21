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

AUTOPLAY_TAG = "🔁 AutoPlay"
AUTOPLAY_BUFFER_SIZE = 5
HISTORY_SIZE = 500
FETCH_TIMEOUT = 35
API_REQUEST_TIMEOUT = 20
API_MAX_RETRIES = 3
API_RETRY_DELAY = 1
API_RETRYABLE = (408, 425, 429, 500, 502, 503, 504)
SEARCH_LIMIT = 20

_enabled: Dict[int, bool] = {}
_buffer: Dict[int, List[dict]] = {}
_history: Dict[int, deque] = {}
_played_ids: Dict[int, set] = {}
_played_titles: Dict[int, set] = {}
_tasks: Dict[int, asyncio.Task] = {}
_locks: Dict[int, asyncio.Lock] = {}
_seeds: Dict[int, Optional[str]] = {}

_YT_ID = re.compile(r"^[A-Za-z0-9_-]{11}$")

TYPE_MARKERS = {
    "slowed_reverb": ("slowed reverb", "slowed + reverb", "slowed and reverb",
                      "slowed version", "slowed", "reverb version"),
    "sped_up": ("sped up", "speed up", "speed-up", "nightcore"),
    "mashup": ("mashup", "mash up", "mash-up", "medley"),
    "remix": ("remix", "remixed", "dj mix", "club mix", "extended mix"),
    "lofi": ("lofi", "lo-fi", "lo fi"),
    "acoustic": ("acoustic", "unplugged"),
    "cover": ("cover", "covered by"),
    "live": ("live performance", "concert", "live"),
}

GENRE_MARKERS = {
    "indie pop": ("indie pop", "indie-pop"),
    "hip hop": ("hip hop", "hip-hop", "rap"),
    "rock": ("alternative rock", "rock", "metal"),
    "punjabi": ("punjabi", "bhangra"),
    "bollywood": ("bollywood", "hindi film"),
    "devotional": ("bhajan", "aarti", "devotional", "mantra", "kirtan"),
    "classical": ("classical", "instrumental", "sitar", "raga"),
    "electronic": ("edm", "electronic", "house", "techno", "trance"),
    "pop": ("dance pop", "synth pop", "pop"),
}

MOOD_MARKERS = {
    "sad": ("sad", "heartbreak", "broken heart", "emotional", "bewafa"),
    "romantic": ("romantic", "love song", "love songs", "ishq", "pyaar"),
    "relaxing": ("relaxing", "relax", "calm", "peaceful", "sleep", "ambient"),
    "chill": ("chill", "lofi", "lo-fi", "mellow", "vibe"),
    "party": ("party", "dance", "club", "energetic", "banger"),
    "happy": ("happy", "feel good", "upbeat"),
    "workout": ("workout", "gym", "motivation", "motivational"),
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
    "auto hindi english punjabi brazilian russian korean japanese spanish arabic "
    "turkish tamil telugu bengali marathi gujarati bhojpuri haryanvi urdu french chinese"
).split()

AUTOPLAY_MOODS = (
    "any romantic sad happy party chill workout bhajan retro rap acoustic funk phonk"
).split()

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
    _db_set_lang(chat_id, lang)
    reset_autoplay_state(chat_id)

def get_autoplay_mood(chat_id: int) -> str:
    return str(_db_get_mood(chat_id) or "any").strip().lower()

def set_autoplay_mood(chat_id: int, mood: str) -> None:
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
    """Clear pending recommendations but retain session no-repeat history."""
    _seeds.pop(chat_id, None)
    _buffer.pop(chat_id, None)
    task = _tasks.pop(chat_id, None)
    if task and not task.done():
        task.cancel()

def toggle_autoplay(chat_id: int) -> bool:
    enabled = not is_autoplay(chat_id)
    start_autoplay(chat_id) if enabled else stop_autoplay(chat_id)
    return enabled

def _seed_id(track: Optional[dict]) -> Optional[str]:
    if not isinstance(track, dict):
        return None
    vid = track.get("vidid") or track.get("video_id") or track.get("id")
    if isinstance(vid, str) and _YT_ID.fullmatch(vid):
        return vid
    try:
        vid = extract_video_id(track.get("url") or track.get("link") or "")
    except Exception:
        vid = None
    return vid if isinstance(vid, str) and _YT_ID.fullmatch(vid) else None

def _to_seconds(value) -> int:
    if value is None:
        return 0
    if isinstance(value, (int, float)):
        return max(0, int(value))
    try:
        parts = [int(part) for part in str(value).strip().split(":")]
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
    return f"{hours}:{minutes:02d}:{secs:02d}" if hours else f"{minutes}:{secs:02d}"

def _candidate(vid, title, duration, channel="") -> Optional[dict]:
    if not isinstance(vid, str) or not _YT_ID.fullmatch(vid) or not title:
        return None
    seconds = _to_seconds(duration)
    if isinstance(channel, dict):
        channel = channel.get("name") or ""
    return {
        "id": vid,
        "title": str(title).strip(),
        "duration_sec": seconds,
        "duration_min": _fmt_duration(seconds) if seconds else "0:00",
        "channel": str(channel or "").strip(),
    }

def _normalise_text(value: str) -> str:
    value = str(value or "").lower()
    value = re.sub(r"[^\w\s]", " ", value, flags=re.UNICODE)
    return re.sub(r"\s+", " ", value).strip()

def _classify_track(track: Optional[dict]) -> dict:
    if not isinstance(track, dict):
        return {"type": None, "genre": None, "mood": None}
    text_value = _normalise_text(
        f"{track.get('title', '')} {track.get('channel', '')} "
        f"{track.get('artist', '')} {track.get('tags', '')}"
    )
    profile = {"type": None, "genre": None, "mood": None}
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
    raw = " ".join(str(track.get(key) or "") for key in
                   ("language", "lang", "title", "channel", "artist", "tags"))
    lowered = raw.lower()
    for language, markers in LANGUAGE_MARKERS.items():
        if any(marker in lowered for marker in markers):
            return language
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

def _build_search_queries(chat_id: int, seed: dict) -> List[str]:
    language = _effective_language(chat_id, seed)
    mood = get_autoplay_mood(chat_id)
    profile_text = _profile_query(seed, mood)
    title = str(seed.get("title") or "").strip()
    artist = str(seed.get("channel") or seed.get("artist") or "").strip()

    queries = []
    if title and artist:
        queries.append(f"{title} {artist} similar songs")
    elif title:
        queries.append(f"songs similar to {title}")
    if artist:
        queries.append(f"{artist} {profile_text} {language} songs")
    queries.append(f"{profile_text} {language} songs")
    queries.append(f"{language} {profile_text} music")

    unique, seen = [], set()
    for query in queries:
        query = re.sub(r"\s+", " ", query).strip()
        if query and query.lower() not in seen:
            seen.add(query.lower())
            unique.append(query)
    return unique[:4]

def _title_key(title: str) -> str:
    title = _normalise_text(title)
    title = re.sub(
        r"\b(official music video|official video|official audio|lyrics video|"
        r"lyric video|lyrics|audio|visualizer|4k|hd|full song|music video)\b",
        " ", title
    )
    title = re.sub(
        r"\b( slowed|slowed reverb|slowed and reverb|speed up|sped up|"
        r"nightcore|remix|reverb|cover|live version)\b", " ", title
    )
    return re.sub(r"\s+", " ", title).strip()

def _title_is_duplicate(title_key: str, previous: set) -> bool:
    if not title_key:
        return False
    if title_key in previous:
        return True
    if len(title_key) >= 12:
        for old in previous:
            if len(old) >= 12 and SequenceMatcher(None, title_key, old).ratio() >= 0.96:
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
    history = _history.setdefault(chat_id, deque(maxlen=HISTORY_SIZE))
    if not history or history[-1].get("vidid") != vid:
        history.append({"vidid": vid, "title": title})

def _is_dup(chat_id: int, vid: str, title: str = "") -> bool:
    if not vid or vid in _played_ids.get(chat_id, set()):
        return True
    key = _title_key(title)
    if _title_is_duplicate(key, _played_titles.get(chat_id, set())):
        return True
    for queued in get_queue(chat_id) or []:
        if not isinstance(queued, dict):
            continue
        if _seed_id(queued) == vid:
            return True
        queued_key = _title_key(queued.get("title") or "")
        if key and queued_key and (
            key == queued_key or (
                min(len(key), len(queued_key)) >= 12
                and SequenceMatcher(None, key, queued_key).ratio() >= 0.96
            )
        ):
            return True
    return False

def _api_root() -> str:
    base = str(getattr(config, "AUTOPLAY_API_URL", "") or "").strip().rstrip("/")
    if base.lower().endswith("/api"):
        base = base[:-4].rstrip("/")
    return base

def _extract_results(data) -> list:
    if not isinstance(data, dict):
        return []
    for key in ("result", "results", "tracks", "videos"):
        result = data.get(key)
        if isinstance(result, list):
            return result
    return []

async def _search(client: aiohttp.ClientSession, base: str, api_key: str,
                  query: str) -> list:
    params = {"q": query, "limit": SEARCH_LIMIT, "api_key": api_key}
    for attempt in range(1, API_MAX_RETRIES + 1):
        try:
            async with client.get(f"{base}/search", params=params) as response:
                if response.status == 200:
                    return _extract_results(await response.json(content_type=None))
                body = (await response.text())[:180]
                logger.warning("[AutoPlay] Search API HTTP %s: %s", response.status, body)
                if response.status not in API_RETRYABLE:
                    return []
        except (asyncio.TimeoutError, aiohttp.ClientError, ValueError) as exc:
            logger.warning("[AutoPlay] Search API request failed: %s", exc)
        if attempt < API_MAX_RETRIES:
            await asyncio.sleep(API_RETRY_DELAY * attempt)
    return []

def _matches_profile(candidate: dict, seed_profile: dict) -> bool:
    found = _classify_track(candidate)
    for key in ("type", "genre", "mood"):
        wanted, actual = seed_profile.get(key), found.get(key)
        if wanted and actual and wanted != actual:
            return False
    return True

def _parse_search_results(chat_id: int, raw_results: list, seed_id: str,
                          seed_profile: dict) -> List[dict]:
    found = []
    max_duration = getattr(config, "MAX_DURATION_SECONDS", None)
    local_seen = set()
    buffered_ids = {item.get("id") for item in _buffer.get(chat_id, [])}
    for raw in raw_results:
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
        vid, seconds = candidate["id"], candidate["duration_sec"]
        if vid == seed_id or vid in local_seen or vid in buffered_ids:
            continue
        if seconds and max_duration and seconds > max_duration:
            continue
        if _is_dup(chat_id, vid, candidate["title"]):
            continue
        if not _matches_profile(candidate, seed_profile):
            continue
        local_seen.add(vid)
        found.append(candidate)
    return found

async def fetch_candidates(chat_id: int, seed: dict) -> List[dict]:
    base = _api_root()
    api_key = str(getattr(config, "AUTOPLAY_API_KEY", "") or "").strip()
    if not base or not api_key:
        logger.error("[AutoPlay] AUTOPLAY_API_URL or AUTOPLAY_API_KEY is missing.")
        return []
    seed_id = _seed_id(seed)
    if not seed_id:
        logger.warning("[AutoPlay] Current track has no valid YouTube video ID.")
        return []

    profile = _classify_track(seed)
    queries = _build_search_queries(chat_id, seed)
    timeout = aiohttp.ClientTimeout(total=API_REQUEST_TIMEOUT)
    candidates, seen = [], set()

    async with aiohttp.ClientSession(timeout=timeout) as client:
        for query in queries:
            raw = await _search(client, base, api_key, query)
            for item in _parse_search_results(chat_id, raw, seed_id, profile):
                if item["id"] in seen:
                    continue
                seen.add(item["id"])
                candidates.append(item)
                if len(candidates) >= AUTOPLAY_BUFFER_SIZE:
                    break
            if len(candidates) >= AUTOPLAY_BUFFER_SIZE:
                break

    logger.info(
        "[AutoPlay] profile type=%s genre=%s mood=%s language=%s candidates=%s",
        profile["type"] or "unknown", profile["genre"] or "unknown",
        profile["mood"] or "unknown", _effective_language(chat_id, seed),
        len(candidates),
    )
    return candidates[:AUTOPLAY_BUFFER_SIZE]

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

    buffer = _buffer.setdefault(chat_id, [])
    for candidate in candidates:
        if len(buffer) >= AUTOPLAY_BUFFER_SIZE:
            break
        if _is_dup(chat_id, candidate["id"], candidate["title"]):
            continue
        buffer.append(candidate)
        try:
            schedule_queue_download({"url": candidate["id"]})
        except Exception as exc:
            logger.warning("[AutoPlay] Download prefetch scheduling failed: %s", exc)

def _start_fill(chat_id: int, seed: dict) -> asyncio.Task:
    task = _tasks.get(chat_id)
    if task and not task.done():
        return task
    task = asyncio.create_task(_fill_buffer(chat_id, seed))
    _tasks[chat_id] = task

    def cleanup(done_task, cid=chat_id):
        if _tasks.get(cid) is done_task:
            _tasks.pop(cid, None)
        if not done_task.cancelled():
            try:
                error = done_task.exception()
                if error:
                    logger.error("[AutoPlay] Background task failed: %s", error)
            except Exception:
                logger.exception("[AutoPlay] Task cleanup failed")

    task.add_done_callback(cleanup)
    return task

def schedule_prefetch(chat_id: int, track: Optional[dict]) -> None:
    try:
        if not isinstance(track, dict) or not is_autoplay(chat_id):
            return
        current_id = _seed_id(track)
        if not current_id:
            return
        if str(track.get("requester")) != AUTOPLAY_TAG and _seeds.get(chat_id) != current_id:
            reset_autoplay_state(chat_id)
            _seeds[chat_id] = current_id
        if len(_buffer.get(chat_id, [])) < AUTOPLAY_BUFFER_SIZE:
            _start_fill(chat_id, track)
    except Exception:
        logger.exception("[AutoPlay] Prefetch scheduling failed")

def _pop_valid(chat_id: int) -> Optional[dict]:
    buffer = _buffer.get(chat_id) or []
    try:
        from ShizuMusic.utils.youtube import _cached
    except Exception:
        _cached = None

    for index, candidate in enumerate(buffer):
        if _is_dup(chat_id, candidate["id"], candidate["title"]):
            continue
        if _cached is None:
            return buffer.pop(index)
        try:
            if _cached(candidate["id"], False):
                return buffer.pop(index)
        except Exception:
            return buffer.pop(index)

    while buffer:
        candidate = buffer.pop(0)
        if not _is_dup(chat_id, candidate["id"], candidate["title"]):
            return candidate
    return None

async def autoplay_next(chat_id: int, last_track: Optional[dict]) -> bool:
    try:
        if not isinstance(last_track, dict) or not is_autoplay(chat_id):
            return False

        lock = _locks.setdefault(chat_id, asyncio.Lock())

        async with lock:
            remember(chat_id, last_track)

            # User-added songs always have priority.
            if get_queue(chat_id):
                return True

            item = _pop_valid(chat_id)

            # Fetch more songs if buffer is empty.
            if not item:
                task = _start_fill(chat_id, last_track)
                deadline = (
                    asyncio.get_running_loop().time() + FETCH_TIMEOUT
                )

                while (
                    not _buffer.get(chat_id)
                    and not task.done()
                    and asyncio.get_running_loop().time() < deadline
                ):
                    await asyncio.sleep(0.2)

                item = _pop_valid(chat_id)

            # Check user queue again before adding autoplay song.
            if get_queue(chat_id):
                return True

            if not item or not is_autoplay(chat_id):
                return False

            # Prevent duplicate songs.
            if _is_dup(chat_id, item["id"], item["title"]):
                return False

            add_to_queue(chat_id, {
                "url": f"https://www.youtube.com/watch?v={item['id']}",
                "title": item["title"],
                "duration": item["duration_min"],
                "duration_seconds": item["duration_sec"],
                "requester": AUTOPLAY_TAG,
                "requester_id": last_track.get("requester_id") or 0,
                "thumbnail": (
                    f"https://i.ytimg.com/vi/{item['id']}/hqdefault.jpg"
                ),
                "vidid": item["id"],
            })

            # Refill buffer in background.
            if not _buffer.get(chat_id):
                _start_fill(chat_id, last_track)

            return True

    except asyncio.CancelledError:
        raise

    except Exception:
        logger.exception("[AutoPlay] autoplay_next failed")
        return False
