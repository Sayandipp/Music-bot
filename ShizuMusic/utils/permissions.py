# ═══════════════════════════════════════════════════════════════
# JANNAT MUSIC — AUTHORIZED MUSIC CONTROLLERS
# Replace this file only:
# ShizuMusic/utils/permissions.py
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


def _is_saved_authorized(chat_id: int, user_id: int) -> bool:
    col = _auth_collection()
    if col is None:
        return False
    try:
        return col.find_one(
            {"_id": int(chat_id), "users": int(user_id)},
            {"_id": 1},
        ) is not None
    except Exception:
        return False


async def is_user_authorized(obj: Union[Message, CallbackQuery]) -> bool:
    """
    Music controls are available to the bot owner, group admins and
    users authorized with /auth in the current group.
    """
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

    if message.chat.type not in (ChatType.SUPERGROUP, ChatType.GROUP, ChatType.CHANNEL):
        return False

    try:
        member = await message._client.get_chat_member(message.chat.id, user.id)
        if member.status in (ChatMemberStatus.OWNER, ChatMemberStatus.ADMINISTRATOR):
            return True
    except Exception:
        pass

    return _is_saved_authorized(message.chat.id, user.id)


async def _is_group_admin(message: Message) -> bool:
    if not message.from_user:
        return False
    try:
        member = await bot.get_chat_member(message.chat.id, message.from_user.id)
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


@bot.on_message(filters.group & filters.command("auth"))
async def auth_user_command(_, message: Message):
    if not await _require_group_admin(message):
        return

    reply = message.reply_to_message
    if not reply or not reply.from_user:
        await rich_send(
            bot,
            message.chat.id,
            rich_heading("ʀᴇᴘʟʏ ʀᴇǫᴜɪʀᴇᴅ", level=3)
            + rich_note("Reply to a user's message with /auth to allow music controls."),
        )
        return

    target = reply.from_user
    if target.is_bot:
        await rich_send(
            bot,
            message.chat.id,
            rich_heading("ɪɴᴠᴀʟɪᴅ ᴜsᴇʀ", level=3)
            + rich_note("Bots cannot be authorized."),
        )
        return

    col = _auth_collection()
    if col is None:
        await rich_send(
            bot,
            message.chat.id,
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
            bot,
            message.chat.id,
            rich_heading("ᴜsᴇʀ ᴀᴜᴛʜᴏʀɪᴢᴇᴅ", level=3)
            + rich_note(f"{target.mention} can now control music in this group."),
        )
    except Exception:
        await rich_send(
            bot,
            message.chat.id,
            rich_heading("ᴅᴀᴛᴀʙᴀsᴇ ᴇʀʀᴏʀ", level=3)
            + rich_note("Could not save this authorization."),
        )


@bot.on_message(filters.group & filters.command("unauth"))
async def unauth_user_command(_, message: Message):
    if not await _require_group_admin(message):
        return

    reply = message.reply_to_message
    if not reply or not reply.from_user:
        await rich_send(
            bot,
            message.chat.id,
            rich_heading("ʀᴇᴘʟʏ ʀᴇǫᴜɪʀᴇᴅ", level=3)
            + rich_note("Reply to the user's message with /unauth to remove access."),
        )
        return

    col = _auth_collection()
    if col is None:
        await rich_send(
            bot,
            message.chat.id,
            rich_heading("ᴅᴀᴛᴀʙᴀsᴇ ᴜɴᴀᴠᴀɪʟᴀʙʟᴇ", level=3)
            + rich_note("MongoDB is not connected; authorization was not changed."),
        )
        return

    try:
        col.update_one(
            {"_id": int(message.chat.id)},
            {"$pull": {"users": int(reply.from_user.id)}},
        )
        await rich_send(
            bot,
            message.chat.id,
            rich_heading("ᴀᴜᴛʜᴏʀɪᴢᴀᴛɪᴏɴ ʀᴇᴍᴏᴠᴇᴅ", level=3)
            + rich_note(f"{reply.from_user.mention} can no longer control music here."),
        )
    except Exception:
        await rich_send(
            bot,
            message.chat.id,
            rich_heading("ᴅᴀᴛᴀʙᴀsᴇ ᴇʀʀᴏʀ", level=3)
            + rich_note("Could not update this authorization."),
        )


@bot.on_message(filters.group & filters.command("authusers"))
async def auth_users_command(_, message: Message):
    if not await _require_group_admin(message):
        return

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
        doc = col.find_one({"_id": int(message.chat.id)}, {"users": 1}) or {}
        user_ids = doc.get("users", [])
    except Exception:
        user_ids = []

    if not user_ids:
        body = "No authorized users in this group."
    else:
        lines = []
        for number, user_id in enumerate(user_ids, 1):
            try:
                user = await bot.get_users(int(user_id))
                lines.append(f"{number}. {user.mention} <code>({user_id})</code>")
            except Exception:
                lines.append(f"{number}. <code>{user_id}</code>")
        body = "\n".join(lines)

    await rich_send(
        bot,
        message.chat.id,
        rich_heading("ᴀᴜᴛʜᴏʀɪᴢᴇᴅ ᴍᴜsɪᴄ ᴄᴏɴᴛʀᴏʟʟᴇʀs", level=3)
        + rich_note(body),
    )
