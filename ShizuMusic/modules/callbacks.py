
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
# ═══════════════════════════════════════════════════════════════

import asyncio
import random

from pyrogram.enums import ParseMode
from pyrogram.types import CallbackQuery

import config
from ShizuMusic import bot, call_py
from ShizuMusic.core.call import leave_vc
from ShizuMusic.core.player import play_song
from ShizuMusic.core.queue import clear_queue, get_queue, peek_current, pop_current, queue_size
from ShizuMusic.utils.buttons import (
    help_back_kb,
    help_menu_home_kb,
    player_controls_kb,
    autoplay_manager_kb,
    start_private_kb,
    support_updates_pills,
)
from ShizuMusic.utils.db import is_thumbnail_enabled, is_user_blocked_db, set_thumbnail_enabled
from ShizuMusic.utils.formatters import short
from ShizuMusic.utils.helpers import delete_file
from ShizuMusic.utils.language import chat_strings
from ShizuMusic.utils.routes import panel_target, register_panel
from ShizuMusic.utils.permissions import is_user_authorized
from nextgram import (
    rich_details,
    rich_esc,
    rich_heading,
    rich_img,
    rich_kv_table,
    rich_note,
    rich_send,
    rich_table,
    rich_edit,
    sanitize_display_name,
)


def _category_html(lang: dict, title: str, desc: str, rows, photo: str = None) -> str:
    """title/desc/rows + photo -> photo + heading + description + Command/Description table + pills."""
    html = ""
    if photo:
        html += rich_img(photo)
    return (
        html
        + rich_heading(title, level=3)
        + f"<p>{desc}</p>"
        + rich_table([lang["kv_command"], lang["kv_description"]], rows)
        + support_updates_pills(lang)
    )


# ── Help menu layout ──────────────────────────────────────────────────────────
#
#   Row 1 : [ᴧᴅᴍɪɴ]  [ᴧ-ᴘʟᴀʏ]  [ɢ-ᴄᴧsᴛ]
#   Row 2 : [ʙʟ-ᴄʜᴧᴛ] [ʙʟ-ᴜsᴇʀs] [ᴘɪɴɢ]
#   Row 3 : [ᴘʟᴀʏ]   [sᴘᴇᴇᴅ]   [ɪɴғᴏ]
#   Row 4 :          [⌯ ʜᴏᴍᴇ ⌯]
#
# ──────────────────────────────────────────────────────────────────

# Help keyboards are built per-request now (with the chat's language) —


def _onboarding_body(lang: dict, uid: int, name: str) -> str:
    """Same private-chat onboarding text as modules/start.py — used by 'go back'."""
    return (
        rich_note(
            lang["onboarding_greeting"].format(uid, rich_esc(name))
            + lang["onboarding_intro"].format(rich_esc(config.BOT_NAME))
        )
        + rich_details(
            lang["onboarding_features_heading"],
            rich_table(lang["onboarding_features_headers"], lang["onboarding_features_rows"]),
            open=True,
        )
        + rich_details(
            lang["onboarding_why_heading"],
            lang["onboarding_why_body"],
            open=True,
        )
        + rich_note(lang["onboarding_powered_by"])
        + support_updates_pills(lang)
    )


# One lock per playback chat prevents overlapping toggle writes/refreshes.
_player_toggle_locks: dict[int, asyncio.Lock] = {}


async def _refresh_player_kb(cbq: CallbackQuery, chat_id: int, lang: dict) -> None:
    """Refresh the existing rich player message in place."""
    try:
        from ShizuMusic.core.player import _now_playing_content, get_panel_content
        from ShizuMusic.modules.seek import get_current_position
        from ShizuMusic.utils.formatters import parse_dur

        song = peek_current(chat_id)
        total = parse_dur(song.get("duration", "0:00")) if song else 0
        elapsed = min(get_current_position(chat_id), total) if song else 0

        content = get_panel_content(chat_id, cbq.message.id)
        if content is None and song:
            content = _now_playing_content(
                song, lang, is_thumbnail_enabled(chat_id)
            )

        if content is None:
            return

        await rich_edit(
            cbq.message,
            content + player_controls_kb(elapsed, total, chat_id, lang),
        )
    except Exception:
        pass


async def _get_autoplay_state_nonblocking(chat_id: int) -> bool:
    """Read autoplay from its in-memory cache, loading the DB only once."""
    from ShizuMusic.core import autoplay

    current = autoplay._enabled.get(chat_id)

    if current is None:
        current = await asyncio.to_thread(
            autoplay._db_get_enabled, chat_id
        )
        autoplay._enabled[chat_id] = current

    return bool(current)


async def _set_autoplay_nonblocking(chat_id: int, enabled: bool) -> bool:
    """Set autoplay without blocking the event loop or writing unchanged state."""
    from ShizuMusic.core import autoplay

    current = await _get_autoplay_state_nonblocking(chat_id)

    if current == enabled:
        return enabled

    autoplay._enabled[chat_id] = enabled

    await asyncio.to_thread(
        autoplay._db_set_enabled, chat_id, enabled
    )

    if enabled:
        current_queue = autoplay.get_queue(chat_id)
        if current_queue:
            autoplay.schedule_prefetch(chat_id, current_queue[0])
    else:
        autoplay.reset_autoplay_state(chat_id)

    return enabled


_AUTOPLAY_MANAGER_FRAMES = (
    ("▂ ▄ ▆ ▄ ▆ ▄ ▂", "✨ MUSIC NEVER STOPS ✨"),
    ("▃ ▅ ▇ ▅ ▃ ▅ ▇", "🎶 FEEL THE MUSIC 🎶"),
    ("▅ ▇ ▄ ▆ ▇ ▄ ▅", "⚡ KEEP THE VIBE ALIVE ⚡"),
    ("▆ ▄ ▇ ▄ ▆ ▇ ▄", "🎧 ENJOY UNLIMITED MUSIC 🎧"),
    ("▂ ▆ ▄ ▇ ▄ ▆ ▂", "▶️ PLAY 24×7 MUSIC ▶️"),
)

_autoplay_managers: dict[int, dict] = {}
_autoplay_manager_locks: dict[int, asyncio.Lock] = {}


def _autoplay_manager_content(frame: int, enabled: bool) -> str:
    equalizer, footer = _AUTOPLAY_MANAGER_FRAMES[
        frame % len(_AUTOPLAY_MANAGER_FRAMES)
    ]

    status = "🟢 ACTIVE" if enabled else "🔴 INACTIVE"

    return (
        "<b>╭━━━━━━━━━━━━━━━━━━━━╮</b>\n"
        "<b>       🎧 JANNAT X MUSIC</b>\n"
        "<b>╰━━━━━━━━━━━━━━━━━━━━╯</b>\n"
        "<b>     ✦ AUTOPLAY MANAGER ✦</b>\n"
        f"<b>       {equalizer}</b>\n"
        "<b>        ♪ MUSIC CONTROL ♪</b>\n"
        f"<b>     ⚡ STATUS: {status}</b>\n"
        "<b>━━━━━━━━━━━━━━━━━━━━</b>\n"
        "<b>   🎶 ENJOY THE MUSIC!</b>\n"
        "<b>   QUICK COMMANDS</b>\n"
        "   <code>/autoplay on</code>\n"
        "   └ Enable Autoplay\n"
        "   <code>/autoplay off</code>\n"
        "   └ Disable Autoplay\n"
        "   ⏳ THIS PANEL WILL AUTO DELETE IN 20 SECONDS\n"
        f"   <b>{footer}</b>\n"
        "<b>━━━━━━━━━━━━━━━━━━━━</b>\n"
        + autoplay_manager_kb()
    )


async def _animate_autoplay_manager(chat_id: int) -> None:
    """Continuously edit only the manager message; the player is never touched."""
    try:
        while True:
            await asyncio.sleep(1.2)

            state = _autoplay_managers.get(chat_id)

            if state is None:
                return

            async with state["lock"]:
                if _autoplay_managers.get(chat_id) is not state:
                    return

                state["frame"] = (
                    state["frame"] + 1
                ) % len(_AUTOPLAY_MANAGER_FRAMES)

                await rich_edit(
                    state["message"],
                    _autoplay_manager_content(
                        state["frame"],
                        state["enabled"],
                    ),
                )

    except asyncio.CancelledError:
        raise


async def _expire_autoplay_manager(chat_id: int, state: dict) -> None:
    """Delete the complete autoplay manager 15 seconds after it was opened.

    Button presses and animation edits do not restart this timer.
    """
    try:
        await asyncio.sleep(20)

        manager_lock = _autoplay_manager_locks.setdefault(
            chat_id, asyncio.Lock()
        )

        async with manager_lock:
            if _autoplay_managers.get(chat_id) is not state:
                return

            _autoplay_managers.pop(chat_id, None)

            animation_task = state.get("task")

            if animation_task and animation_task is not asyncio.current_task():
                animation_task.cancel()
                try:
                    await animation_task
                except asyncio.CancelledError:
                    pass

            try:
                await state["message"].delete()
            except Exception:
                pass

    except asyncio.CancelledError:
        raise


# ══════════════════════════════════════════════════════════════════
#  MAIN CALLBACK HANDLER
# ══════════════════════════════════════════════════════════════════

@bot.on_callback_query()
async def on_callback(client, cbq: CallbackQuery) -> None:

    chat_id = panel_target(cbq.message.chat.id, cbq.message.id)
    user = cbq.from_user
    data = cbq.data
    lang = chat_strings(chat_id)

    # ── Block check ─────────────────────────────────────────────────────
    if user and is_user_blocked_db(user.id):
        await cbq.answer()
        return

    # ── Acknowledge player controls immediately ─────────────────────────
    player_actions = (
        "pause",
        "resume",
        "skip",
        "stop",
        "clear",
        "thumb_toggle",
        "autoplay_toggle",
        "autoplay_mgr_on",
        "autoplay_mgr_off",
        "autoplay_mgr_close",
    )

    if data in player_actions:
        await cbq.answer()
        if not await is_user_authorized(cbq):
            return

    # ── PAUSE ───────────────────────────────────────────────────────────
    if data == "pause":
        try:
            await call_py.pause(chat_id)
            await rich_send(
                bot, chat_id,
                rich_heading(lang["pause_title"], level=3)
                + rich_note(lang["cb_by_footer"].format(user.mention)),
            )
        except Exception:
            await rich_send(bot, chat_id, rich_note(lang["cb_pause_failed_toast"]))

    # ── RESUME ──────────────────────────────────────────────────────────
    elif data == "resume":
        try:
            await call_py.resume(chat_id)
            await rich_send(
                bot, chat_id,
                rich_heading(lang["resume_title"], level=3)
                + rich_note(lang["cb_by_footer"].format(user.mention)),
            )
        except Exception:
            await rich_send(bot, chat_id, rich_note(lang["cb_resume_failed_toast"]))

    # ── SKIP ────────────────────────────────────────────────────────────
    elif data == "skip":
        if not queue_size(chat_id):
            await rich_send(bot, chat_id, rich_note(lang["cb_queue_empty_toast"]))
            return

        skipped = pop_current(chat_id)

        try:
            delete_file(skipped.get("file_path", ""))
        except Exception:
            pass

        await rich_send(
            bot, chat_id,
            rich_heading(lang["skip_skipped_title"], level=3)
            + rich_kv_table([
                (lang["kv_by"], user.mention),
                (lang["kv_song"], f"<code>{rich_esc(short(skipped['title']))}</code>"),
            ]),
        )

        nxt = peek_current(chat_id)

        if not nxt:
            try:
                from ShizuMusic.core.autoplay import autoplay_next
                if await autoplay_next(chat_id, skipped):
                    nxt = peek_current(chat_id)
            except Exception:
                pass

        if nxt:
            try:
                from ShizuMusic.core.autoplay import schedule_prefetch
                schedule_prefetch(chat_id, nxt)
            except Exception:
                pass

            dm = await rich_send(
                bot, chat_id,
                rich_heading(lang["next_track_title"], level=3)
                + rich_kv_table([
                    (lang["kv_song"], f"<code>{rich_esc(short(nxt['title']))}</code>"),
                ]),
            )
            await play_song(chat_id, dm, nxt)
        else:
            await leave_vc(chat_id)
            await rich_send(bot, chat_id, rich_note(lang["cb_queue_empty_toast"]))

    # ── STOP ────────────────────────────────────────────────────────────
    elif data == "stop":
        await leave_vc(chat_id)
        await rich_send(
            bot, chat_id,
            rich_heading(lang["stop_stopped_title"], level=3)
            + rich_note(lang["cb_by_footer"].format(user.mention)),
        )

    # ── CLEAR ───────────────────────────────────────────────────────────
    elif data == "clear":
        clear_queue(chat_id)
        await rich_edit(
            cbq.message,
            rich_heading(lang["clear_cleared_title"], level=3)
            + rich_note(lang["cb_by_footer"].format(user.mention)),
        )

    
    # ── SHOW QUEUE ──────────────────────────────────────────────────────
    elif data == "queue_show":
        await cbq.answer()
        songs = get_queue(chat_id)
        if not songs:
            await rich_send(bot, chat_id, rich_note(lang["cb_queue_empty_toast"]))
        else:
            rows = []
            for index, song in enumerate(songs, 1):
                title = rich_esc(short(song.get("title", "Unknown")))
                duration = rich_esc(song.get("duration", "?"))
                rows.append((f"{index}. {title}", duration))
            await rich_send(
                bot, chat_id,
                rich_heading(f"🎵 QUEUE ({len(songs)} songs)", level=3)
                + rich_kv_table(rows),
            )

    # ── OPEN THE SEPARATE AUTOPLAY MANAGER ──────────────────────────────
    elif data == "autoplay_toggle":

        lock = _autoplay_manager_locks.setdefault(
            chat_id, asyncio.Lock()
        )

        async with lock:
            if chat_id in _autoplay_managers:
                return

            enabled = await _get_autoplay_state_nonblocking(chat_id)

            manager_message = await rich_send(
                bot,
                chat_id,
                _autoplay_manager_content(0, enabled),
            )

            if manager_message:
                register_panel(
                    manager_message.chat.id,
                    manager_message.id,
                    chat_id,
                )

                state = {
                    "message": manager_message,
                    "enabled": enabled,
                    "frame": 0,
                    "lock": asyncio.Lock(),
                    "task": None,
                    "expire_task": None,
                }

                _autoplay_managers[chat_id] = state

                # Animation and fixed 15-second expiry timer.
                # ON/OFF presses never restart the expiry timer.
                state["task"] = asyncio.create_task(
                    _animate_autoplay_manager(chat_id)
                )

                state["expire_task"] = asyncio.create_task(
                    _expire_autoplay_manager(chat_id, state)
                )


    # ── AUTOPLAY MANAGER ON/OFF ────────────────────────────────────────
    elif data in ("autoplay_mgr_on", "autoplay_mgr_off"):

        state = _autoplay_managers.get(chat_id)

        if state is None:
            return

        enabled = data == "autoplay_mgr_on"

        async with state["lock"]:

            if _autoplay_managers.get(chat_id) is not state:
                return

            state["enabled"] = await _set_autoplay_nonblocking(
                chat_id, enabled
            )

            # Edit ONLY the manager message.
            # The 15-second timer is NOT restarted.
            await rich_edit(
                cbq.message,
                _autoplay_manager_content(
                    state["frame"],
                    state["enabled"],
                ),
            )

    # ── CLOSE ONLY THE AUTOPLAY MANAGER ────────────────────────────────
    elif data == "autoplay_mgr_close":

        lock = _autoplay_manager_locks.setdefault(
            chat_id, asyncio.Lock()
        )

        async with lock:

            state = _autoplay_managers.pop(chat_id, None)

            if state:
                # Stop both background tasks.
                for task_name in ("task", "expire_task"):

                    task = state.get(task_name)

                    if task and task is not asyncio.current_task():
                        task.cancel()

                        try:
                            await task
                        except asyncio.CancelledError:
                            pass

            # Delete ONLY the manager message.
            try:
                await cbq.message.delete()
            except Exception:
                pass

    # ── CLOSE PLAYER PANEL (song keeps playing) ────────────────────────
    elif data == "close_player":
        await cbq.answer()

        try:
            from ShizuMusic.core.player import mark_panel_closed
            mark_panel_closed(chat_id, cbq.message.id)
        except Exception:
            pass

        try:
            await cbq.message.delete()
        except Exception:
            pass

        try:
            note = await rich_send(
                bot, chat_id,
                rich_note(lang["player_closed_by"].format(user.mention)),
            )

            await asyncio.sleep(2)
            await note.delete()

        except Exception:
            pass

    # ── NOOP ───────────────────────────────────────────────────────────
    elif data == "noop":
        await cbq.answer()

    # ── CLOSE HELP ────────────────────────────────────────────────────
    elif data == "close_help":
        await cbq.answer()

        try:
            await cbq.message.delete()
        except Exception:
            pass

    # ── HELP ───────────────────────────────────────────────────────────
    elif data == "show_help":
        await cbq.answer()

        uid = cbq.from_user.id
        name = sanitize_display_name(cbq.from_user.first_name)
        photo = random.choice(config.START_PHOTOS)

        content = (
            rich_heading(lang["help_pick_category_title"], level=3)
            + rich_img(photo)
            + rich_note(
                lang["help_pick_category_note"].format(
                    uid, rich_esc(name)
                )
            )
            + rich_details(
                lang["help_features_heading"],
                rich_table(
                    lang["onboarding_features_headers"],
                    lang["help_features_rows"],
                ),
                open=True,
            )
            + rich_note(lang["onboarding_powered_by"])
            + support_updates_pills(lang)
        )

        kb = help_menu_home_kb(lang)

        if getattr(cbq.message, "photo", None):
            try:
                await cbq.message.delete()
            except Exception:
                pass

            await rich_send(bot, chat_id, content + kb)

        else:
            await rich_edit(cbq.message, content + kb)

    elif data == "go_back":
        await _go_back(cbq, lang)

    elif data.startswith("help_"):
        await cbq.answer()

        photo = random.choice(config.START_PHOTOS)
        help_data = lang["help_categories"].get(data)

        if help_data:
            rows = list(help_data["rows"])

            if data == "help_play":
                rows = rows + [
                    (
                        lang["help_play_max_duration"],
                        lang["help_play_max_duration_val"].format(
                            config.MAX_DURATION_SECONDS // 60
                        ),
                    ),
                    (
                        lang["help_play_queue_limit"],
                        lang["help_play_queue_limit_val"].format(
                            config.QUEUE_LIMIT
                        ),
                    ),
                    tuple(lang["help_thumbnail_row"]),
                ]

            text = _category_html(
                lang,
                help_data["title"],
                help_data["desc"],
                rows,
                photo,
            )

            await rich_edit(
                cbq.message,
                text + help_back_kb(lang),
            )


# ── Go back to start message ──────────────────────────────────────────

async def _go_back(cbq: CallbackQuery, lang: dict) -> None:
    await cbq.answer()

    uid = cbq.from_user.id
    name = sanitize_display_name(cbq.from_user.first_name)
    photo = random.choice(config.START_PHOTOS)

    caption = rich_img(photo) + _onboarding_body(
        lang, uid, name
    )

    kb = start_private_kb(lang)
    chat_id = cbq.message.chat.id

    try:
        await cbq.message.delete()
    except Exception:
        pass

    await rich_send(
        bot,
        chat_id,
        caption + kb,
    )
    
