
# ═══════════════════════════════════════════════════════════════
# JANNAT MUSIC — AUTHORIZED MUSIC CONTROLLERS
# ═══════════════════════════════════════════════════════════════

from typing import Union

from pyrogram import filters
from pyrogram.enums import ChatMemberStatus, ChatType
from pyrogram.types import CallbackQuery, Message

import config
from ShizuMusic import bot
from ShizuMusic.utils.db import get_db
from nextgram import rich_heading, rich_note, rich_send

TRUSTED_IDS: set[int] = {777000, config.OWNER_ID}


def _auth_collection():
    db = get_db()
    return db["authorized_users"] if db is not None else None


def _get_auth_data(chat_id: int) -> dict:
    col = _auth_collection()
    if col is None:
        return {}
    try:
        return col.find_one({"_id": int(chat_id)}) or {}
    except Exception:
        return {}


def _is_saved_authorized(chat_id: int, user_id: int) -> bool:
    data = _get_auth_data(chat_id)
    return bool(data.get("all")) or int(user_id) in data.get("users", [])


async def _notify_unauthorized(
    obj: Union[Message, CallbackQuery],
    message: Message,
    user,
) -> None:
    try:
        text = (
            f"{user.mention}, you are not authorized to control the music.\n"
            "Please ask a group admin to authorize you using /auth."
        )
        if isinstance(obj, CallbackQuery):
            await obj.answer(
                "You are not authorized. Ask a group admin to use /auth.",
                show_alert=True,
            )
            await bot.send_message(message.chat.id, text)
        else:
            await message.reply_text(text)
    except Exception:
        pass


async def is_user_authorized(obj: Union[Message, CallbackQuery]) -> bool:
    if isinstance(obj, CallbackQuery):
        message = obj.message
        user = obj.from_user
    elif isinstance(obj, Message):
        message = obj
        user = obj.from_user
    else:
        return False

    if not user or not message:
        return False

    if user.id in TRUSTED_IDS:
        return True

    if message.chat.type not in (
        ChatType.SUPERGROUP,
        ChatType.GROUP,
        ChatType.CHANNEL,
    ):
        return False

    try:
        member = await message._client.get_chat_member(
            message.chat.id, user.id
        )
        if member.status in (
            ChatMemberStatus.OWNER,
            ChatMemberStatus.ADMINISTRATOR,
        ):
            return True
    except Exception:
        pass

    allowed = _is_saved_authorized(message.chat.id, user.id)
    if not allowed:
        await _notify_unauthorized(obj, message, user)
    return allowed


async def _is_group_admin(message: Message) -> bool:
    if not message.from_user:
        return False
    if message.from_user.id in TRUSTED_IDS:
        return True
    try:
        member = await bot.get_chat_member(
            message.chat.id, message.from_user.id
        )
        return member.status in (
            ChatMemberStatus.OWNER,
            ChatMemberStatus.ADMINISTRATOR,
        )
    except Exception:
        return False


async def _require_group_admin(message: Message) -> bool:
    if await _is_group_admin(message):
        return True
    await rich_send(
        bot,
        message.chat.id,
        rich_heading("ᴏɴʟʏ ɢʀᴏᴜᴘ ᴀᴅᴍɪɴs", level=3)
        + rich_note("Only group admins can manage authorized music controllers."),
    )
    return False


async def _is_target_group_admin(message: Message, user_id: int) -> bool:
    """Return True when the target is a Telegram group owner or admin."""
    try:
        member = await bot.get_chat_member(message.chat.id, int(user_id))
        return member.status in (
            ChatMemberStatus.OWNER,
            ChatMemberStatus.ADMINISTRATOR,
        )
    except Exception:
        return False


async def _reject_admin_target(message: Message, target) -> bool:
    """Prevent auth changes to Telegram admins and the group owner."""
    if await _is_target_group_admin(message, target.id):
        await rich_send(
            bot,
            message.chat.id,
            rich_heading("ᴀᴅᴍɪɴ ᴘʀᴏᴛᴇᴄᴛᴇᴅ", level=3)
            + rich_note(
                f"{target.mention} is a group admin/owner. "
                "Admins cannot authorize or unauthorize another admin."
            ),
        )
        return True
    return False


async def _show_auth_usage(message: Message) -> None:
    body = (
        "AUTH USER       /auth (reply to user)\n"
        "AUTH ALL        /auth all\n"
        "AUTH LIST       /auth list\n"
        "UNAUTH USER     /unauth (reply to user)\n"
        "UNAUTH ALL      /unauth all\n\n"
        "Reply to a member's message with /auth or /unauth "
        "to grant or remove their music-control access."
    )
    await rich_send(
        bot,
        message.chat.id,
        rich_heading("ᴀᴜᴛʜ sʏsᴛᴇᴍ — ᴜsᴀɢᴇ", level=3)
        + rich_note(body),
    )


async def _show_auth_list(message: Message) -> None:
    col = _auth_collection()
    if col is None:
        await rich_send(
            bot,
            message.chat.id,
            rich_heading("ᴅᴀᴛᴀʙᴀsᴇ ᴜɴᴀᴠᴀɪʟᴀʙʟᴇ", level=3)
            + rich_note("MongoDB is not connected."),
        )
        return

    try:
        doc = col.find_one({"_id": int(message.chat.id)}) or {}
        user_ids = doc.get("users", [])
        all_enabled = bool(doc.get("all", False))
    except Exception:
        doc = {}
        user_ids = []
        all_enabled = False

    lines = []
    if all_enabled:
        lines.append("✅ ALL GROUP MEMBERS CAN CONTROL MUSIC.")
    if user_ids:
        lines.append("\nAUTHORIZED USERS:")
        for number, user_id in enumerate(user_ids, 1):
            try:
                user = await bot.get_users(int(user_id))
                lines.append(f"{number}. {user.mention} <code>({user_id})</code>")
            except Exception:
                lines.append(f"{number}. <code>{user_id}</code>")
    if not lines:
        lines.append("No authorized users in this group.")

    await rich_send(
        bot,
        message.chat.id,
        rich_heading("ᴀᴜᴛʜᴏʀɪᴢᴇᴅ ᴍᴜsɪᴄ ᴄᴏɴᴛʀᴏʟʟᴇʀs", level=3)
        + rich_note("\n".join(lines)),
    )


@bot.on_message(filters.group & filters.command("auth"))
async def auth_user_command(_, message: Message):
    if not await _require_group_admin(message):
        return

    args = message.command[1:]

    if args and args[0].lower() == "all":
        col = _auth_collection()
        if col is None:
            await rich_send(
                bot, message.chat.id,
                rich_heading("ᴅᴀᴛᴀʙᴀsᴇ ᴜɴᴀᴠᴀɪʟᴀʙʟᴇ", level=3)
                + rich_note("MongoDB is not connected; authorization was not changed."),
            )
            return
        try:
            col.update_one(
                {"_id": int(message.chat.id)},
                {"$set": {"all": True}},
                upsert=True,
            )
            await rich_send(
                bot, message.chat.id,
                rich_heading("ᴀᴜᴛʜᴏʀɪᴢᴇᴅ — ᴀʟʟ ᴍᴇᴍʙᴇʀs", level=3)
                + rich_note("All group members can now control the music."),
            )
        except Exception:
            await rich_send(
                bot, message.chat.id,
                rich_heading("ᴅᴀᴛᴀʙᴀsᴇ ᴇʀʀᴏʀ", level=3)
                + rich_note("Could not enable authorization for all members."),
            )
        return

    if args and args[0].lower() == "list":
        await _show_auth_list(message)
        return

    if args:
        await _show_auth_usage(message)
        return

    reply = message.reply_to_message
    if not reply or not reply.from_user:
        await _show_auth_usage(message)
        return

    target = reply.from_user
    if await _reject_admin_target(message, target):
        return

    if target.is_bot:
        await rich_send(
            bot, message.chat.id,
            rich_heading("ɪɴᴠᴀʟɪᴅ ᴜsᴇʀ", level=3)
            + rich_note("Bots cannot be authorized."),
        )
        return

    col = _auth_collection()
    if col is None:
        await rich_send(
            bot, message.chat.id,
            rich_heading("ᴅᴀᴛᴀʙᴀsᴇ ᴜɴᴀᴠᴀɪʟᴀʙʟᴇ", level=3)
            + rich_note("MongoDB is not connected; authorization was not saved."),
        )
        return

    try:
        col.update_one(
            {"_id": int(message.chat.id)},
            {"$addToSet": {"users": int(target.id)}},
            upsert=True,
        )
        await rich_send(
            bot, message.chat.id,
            rich_heading("ᴜsᴇʀ ᴀᴜᴛʜᴏʀɪᴢᴇᴅ", level=3)
            + rich_note(f"{target.mention} can now control music in this group."),
        )
    except Exception:
        await rich_send(
            bot, message.chat.id,
            rich_heading("ᴅᴀᴛᴀʙᴀsᴇ ᴇʀʀᴏʀ", level=3)
            + rich_note("Could not save this authorization."),
        )


@bot.on_message(filters.group & filters.command("unauth"))
async def unauth_user_command(_, message: Message):
    if not await _require_group_admin(message):
        return

    args = message.command[1:]
    col = _auth_collection()
    if col is None:
        await rich_send(
            bot, message.chat.id,
            rich_heading("ᴅᴀᴛᴀʙᴀsᴇ ᴜɴᴀᴠᴀɪʟᴀʙʟᴇ", level=3)
            + rich_note("MongoDB is not connected; authorization was not changed."),
        )
        return

    if args and args[0].lower() == "all":
        try:
            col.update_one(
                {"_id": int(message.chat.id)},
                {"$set": {"all": False, "users": []}},
                upsert=True,
            )
            await rich_send(
                bot, message.chat.id,
                rich_heading("ᴀʟʟ ᴀᴜᴛʜᴏʀɪᴢᴀᴛɪᴏɴs ʀᴇᴍᴏᴠᴇᴅ", level=3)
                + rich_note("All members and individually authorized users have lost music-control access."),
            )
        except Exception:
            await rich_send(
                bot, message.chat.id,
                rich_heading("ᴅᴀᴛᴀʙᴀsᴇ ᴇʀʀᴏʀ", level=3)
                + rich_note("Could not remove all authorizations."),
            )
        return

    if args:
        await _show_auth_usage(message)
        return

    reply = message.reply_to_message
    if not reply or not reply.from_user:
        await _show_auth_usage(message)
        return

    target = reply.from_user
    if await _reject_admin_target(message, target):
        return

    try:
        col.update_one(
            {"_id": int(message.chat.id)},
            {"$pull": {"users": int(target.id)}},
            upsert=True,
        )
        await rich_send(
            bot, message.chat.id,
            rich_heading("ᴀᴜᴛʜᴏʀɪᴢᴀᴛɪᴏɴ ʀᴇᴍᴏᴠᴇᴅ", level=3)
            + rich_note(f"{target.mention} can no longer control music here."),
        )
    except Exception:
        await rich_send(
            bot, message.chat.id,
            rich_heading("ᴅᴀᴛᴀʙᴀsᴇ ᴇʀʀᴏʀ", level=3)
            + rich_note("Could not update this authorization."),
        )


@bot.on_message(filters.group & filters.command("authusers"))
async def auth_users_legacy_command(_, message: Message):
    if not await _require_group_admin(message):
        return
    await _show_auth_list(message)
