import asyncio
import json
import os
import re
import time
import secrets
from os import environ
from urllib.parse import urlparse
from urllib.request import Request, urlopen
from urllib.error import HTTPError
import urllib.parse
import threading

# Install uvloop before creating any WZGram clients (Linux/Heroku only).
try:
    import uvloop
    uvloop.install()
    print("uvloop enabled")
except ImportError:
    print("uvloop unavailable; using the default asyncio event loop")

from wzgram import Client, filters
from pyrogram.errors import (
    FloodWait,
    InviteHashExpired,
    UserAlreadyParticipant,
    UsernameNotOccupied,
)
from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton
from pyrogram.handlers import MessageHandler


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BOT_TOKEN = environ["TOKEN"]
API_HASH = environ["HASH"]
API_ID = int(environ["ID"])
SESSION_STRING = environ.get("STRING", "").strip()

# WZGram has its own parallel media transfer engine. This setting caps
# simultaneous transfers; it does not directly set per-file chunk workers.
MAX_CONCURRENT_TRANSMISSIONS = max(
    1, min(16, int(environ.get("MAX_CONCURRENT_TRANSMISSIONS", "16")))
)

bot = Client(
    "mybot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    max_concurrent_transmissions=MAX_CONCURRENT_TRANSMISSIONS,
)

acc = (
    Client(
        "myacc",
        api_id=API_ID,
        api_hash=API_HASH,
        session_string=SESSION_STRING,
        max_concurrent_transmissions=MAX_CONCURRENT_TRANSMISSIONS,
    )
    if SESSION_STRING
    else None
)

OWNER_ID = int(environ.get("OWNER_ID", "0"))
TARGET_CHAT_ID = environ.get("TARGET_CHAT_ID", "").strip()
AUTO_UPLOAD = True
TARGET_CONFIG_FILE = "target_config.json"
MAINTENANCE_MODE = False
SOURCE_CHAT_IDS = set()
SOURCE_LAST_IDS = {}
AUTO_DETECT_ENABLED = False
_SOURCE_MONITOR_LOCK = asyncio.Lock()
HEROKU_API_KEY = environ.get("HEROKU_API_KEY", "").strip()
HEROKU_APP_NAME = environ.get("HEROKU_APP_NAME", "").strip()
HEROKU_DYNO_NAME = environ.get("HEROKU_DYNO_NAME", environ.get("DYNO", "worker.1")).strip()

# Keep jobs sequential to avoid exhausting the dyno or Telegram connections.
_job_lock = asyncio.Lock()
_progress_last_edit = {}

_PENDING_FILTERS = {}
_MEDIA_FILTERS = ("Video", "Document", "Photo", "Audio", "Voice",
                  "Animation", "Sticker", "Text")


def _filter_keyboard(key, selected):
    rows, row = [], []
    for media_type in _MEDIA_FILTERS:
        mark = "✅" if media_type in selected else "▫️"
        row.append(InlineKeyboardButton(
            f"{mark} {media_type}",
            callback_data=f"mf:{key}:{media_type.lower()}",
        ))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([InlineKeyboardButton("Done", callback_data=f"mf:{key}:done")])
    rows.append([InlineKeyboardButton("❌ Cancel", callback_data=f"mf:{key}:cancel")])
    return InlineKeyboardMarkup(rows)


def _chat_reference_from_input(value):
    value = value.strip().rstrip("/")
    if value.startswith("@"):
        return value
    if value.startswith(("https://t.me/", "http://t.me/")):
        parts = [part for part in urlparse(value).path.split("/") if part]
        if len(parts) >= 2 and parts[0] == "c" and parts[1].isdigit():
            return int("-100" + parts[1])
        if len(parts) >= 2 and parts[0] == "b":
            return parts[1]
        if parts and parts[0] not in ("+", "joinchat"):
            return parts[0]
        return None
    return value


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
async def safe_call(function, *args, **kwargs):
    """Await a WZGram API call and retry Telegram FloodWait responses."""
    retries = 0
    while True:
        try:
            return await function(*args, **kwargs)
        except FloodWait as error:
            retries += 1
            wait_seconds = int(getattr(error, "value", getattr(error, "x", 1)))
            print(f"FloodWait: sleeping {wait_seconds + 1}s ({retries}/5)")
            await asyncio.sleep(wait_seconds + 1)
            if retries >= 5:
                raise


def _load_target_config():
    global TARGET_CHAT_ID, AUTO_UPLOAD, MAINTENANCE_MODE
    global SOURCE_CHAT_IDS, SOURCE_LAST_IDS, AUTO_DETECT_ENABLED
    try:
        with open(TARGET_CONFIG_FILE, "r", encoding="utf-8") as file:
            data = json.load(file)
        TARGET_CHAT_ID = str(data.get("target_chat_id") or TARGET_CHAT_ID).strip()
        AUTO_UPLOAD = bool(data.get("auto_upload", AUTO_UPLOAD))
        MAINTENANCE_MODE = bool(data.get("maintenance_mode", MAINTENANCE_MODE))
        SOURCE_CHAT_IDS = {int(chat_id) for chat_id in data.get("source_chat_ids", [])}
        SOURCE_LAST_IDS = {
            str(chat_id): int(message_id)
            for chat_id, message_id in data.get("source_last_ids", {}).items()
        }
        AUTO_DETECT_ENABLED = bool(data.get("auto_detect_enabled", AUTO_DETECT_ENABLED))
    except (OSError, ValueError, TypeError):
        pass


def _save_target_config():
    with open(TARGET_CONFIG_FILE, "w", encoding="utf-8") as file:
        json.dump(
            {
                "target_chat_id": TARGET_CHAT_ID,
                "auto_upload": AUTO_UPLOAD,
                "maintenance_mode": MAINTENANCE_MODE,
                "source_chat_ids": sorted(SOURCE_CHAT_IDS),
                "source_last_ids": SOURCE_LAST_IDS,
                "auto_detect_enabled": AUTO_DETECT_ENABLED,
            },
            file,
        )


_load_target_config()


def _is_owner(user_id):
    return bool(OWNER_ID and user_id and int(user_id) == OWNER_ID)


async def _maintenance_notice(message):
    if MAINTENANCE_MODE and not _is_owner(getattr(message.from_user, "id", None)):
        await safe_call(
            bot.send_message, message.chat.id,
            "🛠️ **Bot is currently under maintenance.**\\nPlease try again later.",
            reply_to_message_id=message.id,
        )
        return True
    return False


def _restart_heroku_dyno():
    if not HEROKU_API_KEY or not HEROKU_APP_NAME:
        raise RuntimeError("Set HEROKU_API_KEY and HEROKU_APP_NAME in Heroku Config Vars first.")
    dyno = HEROKU_DYNO_NAME or "worker.1"
    url = ("https://api.heroku.com/apps/" + urllib.parse.quote(HEROKU_APP_NAME, safe="")
           + "/dynos/" + urllib.parse.quote(dyno, safe=""))
    request = Request(url, method="DELETE", headers={
        "Authorization": f"Bearer {HEROKU_API_KEY}",
        "Accept": "application/vnd.heroku+json; version=3",
        "Content-Type": "application/json",
    })
    try:
        with urlopen(request, timeout=20) as response:
            return response.status
    except HTTPError as error:
        detail = error.read(500).decode("utf-8", "replace")
        raise RuntimeError(f"Heroku API error {error.code}: {detail}") from error


def _admin_keyboard():
    label = "🟢 Disable Maintenance" if MAINTENANCE_MODE else "🛠️ Enable Maintenance"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(label, callback_data="admin:maintenance")],
        [InlineKeyboardButton("🔄 Restart Heroku Dyno", callback_data="admin:restart_confirm")],
        [InlineKeyboardButton("✖️ Close", callback_data="admin:close")],
    ])


def _destinations(private_chat_id):
    destinations = [private_chat_id]
    if AUTO_UPLOAD and TARGET_CHAT_ID:
        target = (
            int(TARGET_CHAT_ID)
            if TARGET_CHAT_ID.lstrip("-").isdigit()
            else TARGET_CHAT_ID
        )
        if target != private_chat_id:
            destinations.append(target)
    return destinations


async def _send_copy_to_destinations(
    source_chat_id, source_message_id, private_chat_id, reply_to_id=None
):
    for destination in _destinations(private_chat_id):
        kwargs = {}
        if destination == private_chat_id and reply_to_id:
            kwargs["reply_to_message_id"] = reply_to_id
        await safe_call(
            bot.copy_message,
            destination,
            source_chat_id,
            source_message_id,
            **kwargs,
        )


def _get_message_type(message):
    for attribute, label in (
        ("document", "Document"),
        ("video", "Video"),
        ("animation", "Animation"),
        ("sticker", "Sticker"),
        ("voice", "Voice"),
        ("audio", "Audio"),
        ("photo", "Photo"),
    ):
        if getattr(message, attribute, None):
            return label
    if getattr(message, "text", None):
        return "Text"
    return None


def _parse_post_link(text):
    """Return (chat reference, first message ID, last message ID, link type)."""
    cleaned = text.strip()
    # Accept both compact ranges (1831-1836) and spaced ranges (1831 - 1836).
    match = re.search(r"https?://t\.me/[^\s]+(?:\s*-\s*\d+)?", cleaned)
    if not match:
        return None

    url = match.group(0).rstrip(".,)")
    parsed = urlparse(url)
    parts = [part for part in parsed.path.split("/") if part]

    if len(parts) >= 3 and parts[0] == "c":
        chat_ref = int("-100" + parts[1])
        message_part = parts[2]
    elif len(parts) >= 3 and parts[0] == "b":
        chat_ref = parts[1]
        message_part = parts[2]
    elif len(parts) >= 2:
        chat_ref = parts[0]
        message_part = parts[1]
    else:
        return None

    # Accept compact ranges (1874-1878) and spaced ranges (1874 - 1878).
    # The spaced form can be included in the parsed URL path, so trim and
    # validate both sides instead of relying on a separate suffix match.
    message_part = message_part.replace("?single", "").strip()
    range_match = re.fullmatch(r"(\d+)\s*-\s*(\d+)", message_part)
    if range_match:
        first, last = range_match.groups()
    elif message_part.isdigit():
        first = last = message_part
    else:
        return None

    return chat_ref, int(first), int(last), parts[0]


def _is_private_link(text):
    return "https://t.me/+" in text or "https://t.me/joinchat/" in text


def _target_value():
    return (
        int(TARGET_CHAT_ID)
        if TARGET_CHAT_ID.lstrip("-").isdigit()
        else TARGET_CHAT_ID
    )


class TransferProgress:
    """Thread-safe progress callback for WZGram transfer worker threads."""

    def __init__(self, status_message, label):
        self.status_message = status_message
        self.label = label
        self.loop = asyncio.get_running_loop()
        self.last_time = 0.0
        self.last_bytes = 0
        self.speed = 0.0
        self.last_edit = 0.0
        self._callback_lock = threading.Lock()
        self._last_scheduled = 0.0

    def __call__(self, current, total):
        # WZGram may call this from transfer worker threads. Throttle BEFORE
        # scheduling to the event loop so thousands of chunks cannot create
        # a backlog of progress-update coroutines.
        if self.loop.is_closed():
            return

        now = time.monotonic()
        with self._callback_lock:
            is_final = bool(total and current >= total)
            if not is_final and now - self._last_scheduled < 1.0:
                return
            self._last_scheduled = now

        try:
            future = asyncio.run_coroutine_threadsafe(
                self._update(current, total), self.loop
            )
            # Do not wait on the future from the transfer worker thread.
            future.add_done_callback(
                lambda f: f.exception() if not f.cancelled() else None
            )
        except RuntimeError:
            pass

    async def _update(self, current, total):
        if not total:
            return

        now = time.monotonic()
        elapsed = now - self.last_time
        if elapsed >= 0.5:
            instant = max(0, current - self.last_bytes) / elapsed
            self.speed = instant if not self.speed else (
                0.7 * self.speed + 0.3 * instant
            )
            self.last_time = now
            self.last_bytes = current

        if now - self.last_edit < 1.2 and current < total:
            return
        self.last_edit = now

        percent = min(100.0, current * 100.0 / total)
        filled = int(percent // 10)
        bar = "█" * filled + "░" * (10 - filled)
        speed_text = (
            f"{self.speed / (1024 * 1024):.2f} MB/s"
            if self.speed > 0
            else "Calculating…"
        )
        remaining = max(0, total - current)
        eta = int(remaining / self.speed) if self.speed > 0 else 0
        eta_text = f"{eta // 60:02d}:{eta % 60:02d}" if self.speed > 0 else "Calculating…"

        details = (
            f"{self.label}\n"
            f"`{bar}` **{percent:.1f}%**\n"
            f"**Size:** {current / 1048576:.1f} / {total / 1048576:.1f} MB\n"
            f"**Speed:** {speed_text}\n"
            f"**ETA:** {eta_text}"
        )
        try:
            await safe_call(
                bot.edit_message_text,
                self.status_message.chat.id,
                self.status_message.id,
                details,
            )
        except Exception:
            # Ignore unchanged-message and transient edit errors.
            pass


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------
@bot.on_message(filters.command(["start"]))
async def send_start(client, message):
    await safe_call(
        bot.send_message,
        message.chat.id,
        f"**♻️ 𝙷𝚒** **{message.from_user.mention}**, "
        "**𝐈 𝐚𝐦 𝐒𝐚𝐯𝐞 𝐑𝐞𝐬𝐭𝐫𝐢𝐜𝐭𝐞𝐝 𝐁𝐨𝐭, 𝐈 𝐜𝐚𝐧 𝐬𝐞𝐧𝐝 𝐲𝐨𝐮 "
        "𝐫𝐞𝐬𝐭𝐫𝐢𝐜𝐭𝐞𝐝 𝐜𝐨𝐧𝐭𝐞𝐧𝐭 𝐛𝐲 𝐢𝐭'𝐬 𝐩𝐨𝐬𝐭 𝐥𝐢𝐧𝐤**\n\n"
        "Send a Telegram post link to get started.\n\n"
        ,
        reply_markup=InlineKeyboardMarkup(
            [[InlineKeyboardButton(
                "☢️ 𝐁𝐨𝐭 𝐃𝐞𝐯𝐞𝐥𝐨𝐩𝐞𝐫",
                url="tg://openmessage?user_id=7771180127",
            )]]
        ),
        reply_to_message_id=message.id,
    )


@bot.on_message(filters.command(["settarget"]) & filters.private)
async def set_target_command(client, message):
    global TARGET_CHAT_ID
    if len(message.command) < 2:
        return await safe_call(
            bot.send_message,
            message.chat.id,
            "Usage: `/settarget -1001234567890` or `/settarget @channelusername`",
        )

    value = message.command[1].strip()
    try:
        candidate = str(int(value)) if value.lstrip("-").isdigit() else value
        chat = await safe_call(
            bot.get_chat,
            int(candidate) if candidate.lstrip("-").isdigit() else candidate,
        )
        TARGET_CHAT_ID = candidate
        _save_target_config()
        await safe_call(
            bot.send_message,
            message.chat.id,
            f"✅ Target set to **{chat.title or chat.first_name or TARGET_CHAT_ID}** "
            f"(`{TARGET_CHAT_ID}`).",
        )
    except Exception as error:
        await safe_call(
            bot.send_message,
            message.chat.id,
            f"❌ Could not access that chat: `{str(error)[:400]}`\n"
            "Add the bot to the group/channel first and give it posting permission.",
        )


@bot.on_message(filters.command(["removetarget"]) & filters.private)
async def remove_target_command(client, message):
    global TARGET_CHAT_ID, AUTO_UPLOAD
    if not TARGET_CHAT_ID:
        return await safe_call(
            bot.send_message, message.chat.id, "ℹ️ No target is currently configured."
        )

    old_target = TARGET_CHAT_ID
    TARGET_CHAT_ID = ""
    AUTO_UPLOAD = False
    _save_target_config()
    await safe_call(
        bot.send_message,
        message.chat.id,
        f"✅ Target `{old_target}` removed. Auto upload is now **OFF**.",
    )


@bot.on_message(filters.command(["mytargets"]) & filters.private)
async def my_targets_command(client, message):
    status = "ON" if AUTO_UPLOAD else "OFF"
    await safe_call(
        bot.send_message,
        message.chat.id,
        f"**Target:** `{TARGET_CHAT_ID or 'Not set'}`\n**Auto upload:** `{status}`",
    )


@bot.on_message(filters.command(["autoupload"]) & filters.private)
async def auto_upload_command(client, message):
    global AUTO_UPLOAD
    if len(message.command) < 2 or message.command[1].lower() not in ("on", "off"):
        return await safe_call(
            bot.send_message,
            message.chat.id,
            "Usage: `/autoupload on` or `/autoupload off`",
        )
    if message.command[1].lower() == "on" and not TARGET_CHAT_ID:
        return await safe_call(
            bot.send_message,
            message.chat.id,
            "❌ Set a target first using `/settarget`.",
        )

    AUTO_UPLOAD = message.command[1].lower() == "on"
    _save_target_config()
    await safe_call(
        bot.send_message,
        message.chat.id,
        f"✅ Auto upload **{'ON' if AUTO_UPLOAD else 'OFF'}**.",
    )


# ---------------------------------------------------------------------------
# Automatic new-post detection
# ---------------------------------------------------------------------------
def _source_monitor_client():
    """Prefer the connected user session for channels the bot cannot join."""
    return acc if acc is not None else bot


@bot.on_message(filters.command(["addsource"]) & filters.private)
async def add_source_command(client, message):
    global SOURCE_CHAT_IDS, SOURCE_LAST_IDS
    if not _is_owner(getattr(message.from_user, "id", None)):
        return await safe_call(bot.send_message, message.chat.id, "⛔ Owner only.")
    if len(message.command) < 2:
        return await safe_call(
            bot.send_message, message.chat.id,
            "**Add a source using one post link:**\n"
            "`/addsource https://t.me/channelname/123`\n\n"
            "For private channels, use a post link such as:\n"
            "`/addsource https://t.me/c/1234567890/123`\n\n"
            "Your connected user account must already be a member of the source channel.",
            reply_to_message_id=message.id,
        )

    link = message.text.split(maxsplit=1)[1].strip()
    parsed = _parse_post_link(link)
    if not parsed:
        return await safe_call(
            bot.send_message, message.chat.id,
            "❌ I couldn't read that post link. Send a single Telegram post link, not a range.",
            reply_to_message_id=message.id,
        )

    chat_ref, first_id, last_id, _ = parsed
    if first_id != last_id:
        return await safe_call(
            bot.send_message, message.chat.id,
            "❌ Please send one post link, not a message range.",
            reply_to_message_id=message.id,
        )

    source_client = _source_monitor_client()
    status = await safe_call(
        bot.send_message, message.chat.id,
        "🔎 **Checking source access…**", reply_to_message_id=message.id,
    )
    try:
        chat = await safe_call(source_client.get_chat, chat_ref)
        source_post = await safe_call(source_client.get_messages, chat.id, first_id)
        if not source_post or getattr(source_post, "empty", False):
            raise RuntimeError("That post is unavailable to the connected account.")

        SOURCE_CHAT_IDS.add(int(chat.id))
        SOURCE_LAST_IDS[str(chat.id)] = max(
            int(first_id), int(SOURCE_LAST_IDS.get(str(chat.id), 0))
        )
        _save_target_config()
        protected = bool(
            getattr(source_post, "has_protected_content", False)
            or getattr(chat, "has_protected_content", False)
        )
        text = (
            f"✅ **Source added successfully**\n\n"
            f"**Channel:** {chat.title or chat.first_name or chat.id}\n"
            f"**Chat ID:** `{chat.id}`\n"
            f"**Starting after post:** `{first_id}`\n"
            f"**Monitoring:** {'ON' if AUTO_DETECT_ENABLED else 'OFF'}"
        )
        if protected:
            text += (
                "\n\n⚠️ This channel has protected content. New-post detection may work, "
                "but Telegram will block copying/downloading protected posts."
            )
        text += "\n\nUse `/autodetect on` to start monitoring."
        await safe_call(bot.edit_message_text, message.chat.id, status.id, text)
    except Exception as error:
        await safe_call(
            bot.edit_message_text, message.chat.id, status.id,
            "❌ **Could not add this source.**\n"
            f"`{str(error)[:600]}`\n\n"
            "Make sure your connected user account has joined the channel and can open that post.",
        )


@bot.on_message(filters.command(["sources"]) & filters.private)
async def sources_command(client, message):
    if not _is_owner(getattr(message.from_user, "id", None)):
        return await safe_call(bot.send_message, message.chat.id, "⛔ Owner only.")
    if not SOURCE_CHAT_IDS:
        return await safe_call(bot.send_message, message.chat.id, "📭 No source channels added yet. Use `/addsource <post-link>`. ")
    lines = ["**📡 MONITORED SOURCES**"]
    source_client = _source_monitor_client()
    for chat_id in sorted(SOURCE_CHAT_IDS):
        try:
            chat = await safe_call(source_client.get_chat, chat_id)
            title = chat.title or chat.first_name or str(chat_id)
        except Exception:
            title = str(chat_id)
        lines.append(f"• **{title}** — `{chat_id}` (after `{SOURCE_LAST_IDS.get(str(chat_id), 0)}`)")
    lines.append(f"\nAuto detection: **{'ON' if AUTO_DETECT_ENABLED else 'OFF'}**")
    await safe_call(bot.send_message, message.chat.id, "\n".join(lines))


@bot.on_message(filters.command(["removesource"]) & filters.private)
async def remove_source_command(client, message):
    global SOURCE_CHAT_IDS, SOURCE_LAST_IDS
    if not _is_owner(getattr(message.from_user, "id", None)):
        return await safe_call(bot.send_message, message.chat.id, "⛔ Owner only.")
    if len(message.command) < 2:
        return await safe_call(
            bot.send_message, message.chat.id,
            "Usage: `/removesource <channel username or post link>`\n"
            "For a private channel, use a post link from that channel.",
        )
    value = message.text.split(maxsplit=1)[1].strip()
    parsed = _parse_post_link(value)
    source_client = _source_monitor_client()
    try:
        if parsed:
            chat_ref = parsed[0]
            chat = await safe_call(source_client.get_chat, chat_ref)
            chat_id = int(chat.id)
        else:
            chat_ref = _chat_reference_from_input(value)
            chat = await safe_call(source_client.get_chat, chat_ref)
            chat_id = int(chat.id)
        if chat_id not in SOURCE_CHAT_IDS:
            return await safe_call(bot.send_message, message.chat.id, "ℹ️ That channel is not in your source list.")
        SOURCE_CHAT_IDS.discard(chat_id)
        SOURCE_LAST_IDS.pop(str(chat_id), None)
        _save_target_config()
        await safe_call(bot.send_message, message.chat.id, f"✅ Removed **{chat.title or chat_id}** from automatic monitoring.")
    except Exception as error:
        await safe_call(bot.send_message, message.chat.id, f"❌ Could not remove source: `{str(error)[:400]}`")


@bot.on_message(filters.command(["autodetect"]) & filters.private)
async def autodetect_command(client, message):
    global AUTO_DETECT_ENABLED
    if not _is_owner(getattr(message.from_user, "id", None)):
        return await safe_call(bot.send_message, message.chat.id, "⛔ Owner only.")
    if len(message.command) < 2 or message.command[1].lower() not in ("on", "off"):
        return await safe_call(
            bot.send_message, message.chat.id,
            f"Automatic detection is **{'ON' if AUTO_DETECT_ENABLED else 'OFF'}**.\n"
            "Usage: `/autodetect on` or `/autodetect off`\n"
            "Add sources with `/addsource <post-link>`.",
        )
    if message.command[1].lower() == "on" and not SOURCE_CHAT_IDS:
        return await safe_call(bot.send_message, message.chat.id, "❌ Add at least one source first using `/addsource <post-link>`. ")
    AUTO_DETECT_ENABLED = message.command[1].lower() == "on"
    _save_target_config()
    await safe_call(
        bot.send_message, message.chat.id,
        f"📡 Automatic new-post detection is now **{'ON' if AUTO_DETECT_ENABLED else 'OFF'}**.\n"
        f"Sources: `{len(SOURCE_CHAT_IDS)}`",
    )


async def _monitor_new_source_post(client, message):
    """Copy new eligible channel posts from configured sources exactly once."""
    if not AUTO_DETECT_ENABLED or not message or not getattr(message, "chat", None):
        return
    chat_id = int(message.chat.id)
    if chat_id not in SOURCE_CHAT_IDS:
        return
    message_id = int(message.id)
    key = str(chat_id)
    async with _SOURCE_MONITOR_LOCK:
        last_id = int(SOURCE_LAST_IDS.get(key, 0))
        if message_id <= last_id:
            return
        # Persist the high-water mark even for protected/unsupported posts so
        # a failed copy is not repeatedly attempted on duplicate updates.
        SOURCE_LAST_IDS[key] = message_id
        _save_target_config()
        if getattr(message, "empty", False):
            return
        protected = bool(
            getattr(message, "has_protected_content", False)
            or getattr(message.chat, "has_protected_content", False)
        )
        if protected:
            try:
                await safe_call(
                    bot.send_message, OWNER_ID,
                    f"⚠️ New post detected in `{chat_id}` (message `{message_id}`), "
                    "but Telegram marks it as protected, so it cannot be copied.",
                )
            except Exception as notify_error:
                print(f"Could not notify owner about protected source post: {notify_error!r}")
            return

        # User-session monitoring can save into Saved Messages when no target
        # channel is configured. Bot monitoring falls back to the owner's DM.
        if TARGET_CHAT_ID and AUTO_UPLOAD:
            destination = _target_value()
        else:
            destination = "me" if client is acc else OWNER_ID
        try:
            await safe_call(client.copy_message, destination, chat_id, message_id)
            print(f"Auto-detected and copied source post {chat_id}/{message_id} to {destination}")
        except Exception as error:
            print(f"Auto-detect copy failed for {chat_id}/{message_id}: {error!r}")
            try:
                await safe_call(
                    bot.send_message, OWNER_ID,
                    f"❌ New post detected in `{chat_id}` (message `{message_id}`), "
                    f"but copying failed: `{str(error)[:350]}`",
                )
            except Exception:
                pass


# Register a channel-post listener on the connected user account when present;
# otherwise use the bot account (which must be an admin in each source channel).
_monitor_client = acc if acc is not None else bot
_monitor_client.add_handler(MessageHandler(_monitor_new_source_post, filters.incoming), group=50)


# ---------------------------------------------------------------------------
# Owner controls
# ---------------------------------------------------------------------------
@bot.on_message(filters.command(["admin", "maintenance", "restart"]) & filters.private)
async def admin_command(client, message):
    if not _is_owner(getattr(message.from_user, "id", None)):
        return await safe_call(bot.send_message, message.chat.id, "⛔ Owner only.")
    if message.command[0].lower() == "maintenance":
        global MAINTENANCE_MODE
        if len(message.command) > 1 and message.command[1].lower() in ("on", "off"):
            MAINTENANCE_MODE = message.command[1].lower() == "on"
            _save_target_config()
            return await safe_call(bot.send_message, message.chat.id,
                f"🛠️ Maintenance mode: **{'ON' if MAINTENANCE_MODE else 'OFF'}**")
    if message.command[0].lower() == "restart":
        return await safe_call(bot.send_message, message.chat.id,
            "⚠️ Restart the configured Heroku dyno?",
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("✅ Confirm Restart", callback_data="admin:restart"),
                InlineKeyboardButton("Cancel", callback_data="admin:close"),
            ]]))
    await safe_call(bot.send_message, message.chat.id,
        f"**⚙️ BOT CONTROL PANEL**\\n\\nMaintenance: **{'ON' if MAINTENANCE_MODE else 'OFF'}**\\n"
        f"Heroku dyno: `{HEROKU_DYNO_NAME or 'worker.1'}`",
        reply_markup=_admin_keyboard())


@bot.on_callback_query(filters.regex(r"^admin:"))
async def admin_callback(client, query):
    if not _is_owner(getattr(query.from_user, "id", None)):
        return await query.answer("Owner only.", show_alert=True)
    global MAINTENANCE_MODE
    action = query.data.split(":", 1)[1]
    if action == "close":
        await query.answer("Closed.")
        try:
            await safe_call(bot.delete_messages, query.message.chat.id, query.message.id)
        except Exception:
            await safe_call(bot.edit_message_reply_markup, query.message.chat.id,
                            query.message.id, reply_markup=None)
        return
    if action == "maintenance":
        MAINTENANCE_MODE = not MAINTENANCE_MODE
        _save_target_config()
        await query.answer(f"Maintenance {'enabled' if MAINTENANCE_MODE else 'disabled'}.")
        return await safe_call(bot.edit_message_text, query.message.chat.id, query.message.id,
            f"**⚙️ BOT CONTROL PANEL**\\n\\nMaintenance: **{'ON' if MAINTENANCE_MODE else 'OFF'}**\\n"
            f"Heroku dyno: `{HEROKU_DYNO_NAME or 'worker.1'}`",
            reply_markup=_admin_keyboard())
    if action == "restart":
        await query.answer("Sending restart request…")
        try:
            status = await asyncio.to_thread(_restart_heroku_dyno)
            await safe_call(bot.edit_message_text, query.message.chat.id, query.message.id,
                f"✅ Heroku accepted the restart request (HTTP {status}). The bot should reconnect shortly.")
        except Exception as error:
            await safe_call(bot.edit_message_text, query.message.chat.id, query.message.id,
                f"❌ **Restart failed:**\\n`{str(error)[:700]}`")


# ---------------------------------------------------------------------------
# Help, recent-post lookup, and media-filter callbacks
# ---------------------------------------------------------------------------
@bot.on_message(filters.command(["h", "help"]))
async def help_command(client, message):
    help_text = USAGE + """**🛠️ Available Commands**

/start - Show the welcome message.
/h or /help - Show usage instructions and all commands.
/recent @groupusername - Get the latest post link from a public group/channel.
/videofind <message-range-link> - Count videos and return links to video posts.
/settarget <chat_id or @username> - Set the destination chat for auto-upload.
/removetarget - Remove the configured destination and turn auto-upload off.
/mytargets - Show the configured destination and auto-upload status.
/autoupload on|off - Enable or disable automatic uploads to the destination.
/admin - Open the owner control panel.
/maintenance on|off - Enable or disable maintenance mode (owner only).
/restart - Confirm and restart the configured Heroku dyno (owner only).
/addsource <post-link> - Add a channel by one of its post links (owner only).
/sources - List monitored source channels (owner only).
/removesource <channel or post link> - Remove a monitored channel (owner only).
/autodetect on|off - Enable or pause automatic new-post detection (owner only).

**Examples**
`/settarget @mychannel`
`/autoupload on`
`/recent @publicgroup`
`/addsource https://t.me/channelname/123`
`/autodetect on`
"""
    await safe_call(
        bot.send_message,
        message.chat.id,
        help_text,
        reply_to_message_id=message.id,
    )


@bot.on_message(filters.command(["recent"]))
async def recent_command(client, message):
    if await _maintenance_notice(message):
        return
    if len(message.command) < 2:
        return await safe_call(
            bot.send_message, message.chat.id,
            "Usage: `/recent @groupusername` or `/recent https://t.me/groupusername`",
            reply_to_message_id=message.id,
        )

    chat_ref = _chat_reference_from_input(message.command[1])
    if chat_ref is None:
        return await safe_call(bot.send_message, message.chat.id, "❌ Invalid group/channel link.")

    source_client = bot
    try:
        chat = await safe_call(bot.get_chat, chat_ref)
    except Exception:
        if acc is None:
            return await safe_call(
                bot.send_message, message.chat.id,
                "❌ I cannot access this group. For private groups, configure STRING "
                "and make sure the user session has joined the group.",
                reply_to_message_id=message.id,
            )
        source_client = acc
        try:
            chat = await safe_call(acc.get_chat, chat_ref)
        except Exception as error:
            return await safe_call(
                bot.send_message, message.chat.id,
                f"❌ Could not access the group: `{str(error)[:300]}`",
                reply_to_message_id=message.id,
            )

    try:
        latest = None
        async for item in source_client.get_chat_history(chat.id, limit=50):
            if (
                item
                and not getattr(item, "empty", False)
                and (item.text or item.caption or _get_message_type(item))
            ):
                latest = item
                break
        if latest is None:
            return await safe_call(bot.send_message, message.chat.id, "No recent post was found.")

        if getattr(chat, "username", None):
            post_link = f"https://t.me/{chat.username}/{latest.id}"
        else:
            raw_id = str(chat.id)
            internal_id = raw_id[4:] if raw_id.startswith("-100") else raw_id
            post_link = f"https://t.me/c/{internal_id}/{latest.id}"

        await safe_call(
            bot.send_message, message.chat.id,
            f"**Latest post in {chat.title or chat.first_name or 'group'}:**\n{post_link}",
            reply_to_message_id=message.id, disable_web_page_preview=True,
        )
    except Exception as error:
        await safe_call(
            bot.send_message, message.chat.id,
            f"❌ Could not find the latest post: `{str(error)[:300]}`",
            reply_to_message_id=message.id,
        )


# ---------------------------------------------------------------------------
# Video Finder
# ---------------------------------------------------------------------------
def _is_video_message(message):
    """Recognize native videos, video notes, and video documents."""
    if getattr(message, "video", None) or getattr(message, "video_note", None):
        return True
    document = getattr(message, "document", None)
    if document:
        mime_type = (getattr(document, "mime_type", None) or "").lower()
        if mime_type.startswith("video/"):
            return True
        # Some Telegram clients omit MIME type but expose a video attribute.
        for attribute in (getattr(document, "attributes", None) or []):
            if "video" in type(attribute).__name__.lower():
                return True
    return False


def _message_link(chat, message_id):
    username = getattr(chat, "username", None)
    if username:
        return f"https://t.me/{username}/{message_id}"
    raw_id = str(getattr(chat, "id", ""))
    internal_id = raw_id[4:] if raw_id.startswith("-100") else raw_id
    if not internal_id.isdigit():
        return None
    return f"https://t.me/c/{internal_id}/{message_id}"


@bot.on_message(filters.command(["videofind"]) & filters.private)
async def video_find_command(client, message):
    if await _maintenance_notice(message):
        return
    """Scan a Telegram message range and return links to video posts."""
    if len(message.command) < 2:
        return await safe_call(
            bot.send_message,
            message.chat.id,
            "**Usage:** `/videofind https://t.me/c/4452168104/4123-4130`\n\n"
            "You can also use a public channel range, such as "
            "`/videofind https://t.me/channelname/100-120`.\n"
            "For private chats, the configured user session must already have access.",
            reply_to_message_id=message.id,
        )

    link_text = " ".join(message.command[1:]).strip()
    parsed = _parse_post_link(link_text)
    if not parsed:
        return await safe_call(
            bot.send_message,
            message.chat.id,
            "❌ Invalid Telegram message-range link. Example:\n"
            "`/videofind https://t.me/c/4452168104/4123-4130`",
            reply_to_message_id=message.id,
        )

    chat_ref, first_id, last_id, link_kind = parsed
    if last_id < first_id:
        first_id, last_id = last_id, first_id
    total_ids = last_id - first_id + 1
    # Protect the bot from accidentally being asked to scan enormous ranges.
    max_scan = max(1, min(2000, int(environ.get("VIDEOFIND_MAX_MESSAGES", "500"))))
    if total_ids > max_scan:
        return await safe_call(
            bot.send_message,
            message.chat.id,
            f"⚠️ This range contains **{total_ids}** message IDs. "
            f"The current scan limit is **{max_scan}**. Split it into smaller ranges "
            "or increase `VIDEOFIND_MAX_MESSAGES` in your Heroku config.",
            reply_to_message_id=message.id,
        )

    status = await safe_call(
        bot.send_message,
        message.chat.id,
        f"🔎 **Scanning messages…**\nRange: `{first_id}–{last_id}`\n"
        f"Messages to check: `{total_ids}`",
        reply_to_message_id=message.id,
    )

    # Private /c/ links require the logged-in user session. Public links are
    # tried with the bot first and then the user session if needed.
    source_client = acc if link_kind in ("c", "b") else bot
    if source_client is None:
        await safe_call(
            bot.edit_message_text,
            message.chat.id,
            status.id,
            "❌ **User session is not configured.** Add `STRING` and make sure "
            "that account has access to the private chat/channel.",
        )
        return

    try:
        try:
            chat = await safe_call(source_client.get_chat, chat_ref)
        except Exception:
            if source_client is bot and acc is not None:
                source_client = acc
                chat = await safe_call(source_client.get_chat, chat_ref)
            else:
                raise

        found_links = []
        checked = 0
        inaccessible = 0
        # Batch IDs to reduce Telegram API round trips while keeping requests
        # comfortably below the API's multi-message retrieval limit.
        for batch_start in range(first_id, last_id + 1, 100):
            ids = list(range(batch_start, min(batch_start + 100, last_id + 1)))
            try:
                batch = await safe_call(source_client.get_messages, chat.id, ids)
                if not isinstance(batch, (list, tuple)):
                    batch = [batch]
                checked += len(ids)
                for source_message in batch:
                    if not source_message or getattr(source_message, "empty", False):
                        continue
                    if _is_video_message(source_message):
                        post_url = _message_link(chat, source_message.id)
                        if post_url:
                            found_links.append((source_message.id, post_url))
            except Exception as batch_error:
                # Fall back to individual IDs so one bad item does not hide
                # otherwise accessible videos in the same range.
                print(f"Video Finder batch failed: {batch_error!r}")
                for message_id in ids:
                    try:
                        item = await safe_call(source_client.get_messages, chat.id, message_id)
                        checked += 1
                        if item and not getattr(item, "empty", False) and _is_video_message(item):
                            post_url = _message_link(chat, item.id)
                            if post_url:
                                found_links.append((item.id, post_url))
                    except Exception as item_error:
                        inaccessible += 1
                        print(f"Video Finder could not inspect {message_id}: {item_error!r}")

        found_links.sort(key=lambda item: item[0])
        header = (
            "🎬 **VIDEO SCAN COMPLETE**\n"
            f"**Videos found:** `{len(found_links)}`\n"
            f"**Messages checked:** `{checked}` / `{total_ids}`"
        )
        if inaccessible:
            header += f"\n**Could not inspect:** `{inaccessible}`"
        if not found_links:
            result_text = header + "\n\nNo videos were found in this range."
            await safe_call(bot.edit_message_text, message.chat.id, status.id, result_text)
            return

        # Keep each Telegram message below the 4096-character text limit.
        chunks = []
        current = header + "\n\n**Video links:**"
        for index, (message_id, post_url) in enumerate(found_links, 1):
            line = f"\n{index}. [Video message {message_id}]({post_url})"
            if len(current) + len(line) > 3800:
                chunks.append(current)
                current = "**Video links (continued):**"
            current += line
        chunks.append(current)

        await safe_call(bot.edit_message_text, message.chat.id, status.id, chunks[0], disable_web_page_preview=True)
        for chunk in chunks[1:]:
            await safe_call(
                bot.send_message,
                message.chat.id,
                chunk,
                reply_to_message_id=message.id,
                disable_web_page_preview=True,
            )
    except Exception as error:
        print(f"Video Finder failed: {error!r}")
        await safe_call(
            bot.edit_message_text,
            message.chat.id,
            status.id,
            "❌ **Video scan failed.**\n"
            f"`{str(error)[:700]}`\n\n"
            "Check that the bot or connected user account can access the source chat.",
        )


@bot.on_callback_query(filters.regex(r"^mf:"))
async def media_filter_callback(client, query):
    try:
        _, key_text, choice = query.data.split(":", 2)
        state_key = (query.message.chat.id, key_text)
        state = _PENDING_FILTERS.get(state_key)
        prompt_id = query.message.id
        if not state:
            return await query.answer("This selection has expired.", show_alert=True)
        if query.from_user.id != state["owner_id"]:
            return await query.answer("This filter belongs to another user.", show_alert=True)

        if choice == "cancel":
            _PENDING_FILTERS.pop(state_key, None)
            # Delete the selection prompt when the user cancels.
            try:
                await safe_call(
                    bot.delete_messages,
                    query.message.chat.id,
                    prompt_id,
                )
            except Exception:
                await safe_call(
                    bot.edit_message_reply_markup,
                    query.message.chat.id,
                    prompt_id,
                    reply_markup=None,
                )
            await query.answer("Cancelled.")
            await safe_call(
                bot.send_message,
                query.message.chat.id,
                "❌ Media selection cancelled.",
                reply_to_message_id=state["original_message"].id,
            )
            return

        if choice == "done":
            if not state["selected"]:
                return await query.answer("Select at least one media type.", show_alert=True)
            _PENDING_FILTERS.pop(state_key, None)
            # Remove the whole selection prompt after the user confirms.
            try:
                await safe_call(
                    bot.delete_messages,
                    query.message.chat.id,
                    prompt_id,
                )
            except Exception:
                # If deletion is unavailable, at least remove the buttons.
                await safe_call(
                    bot.edit_message_reply_markup,
                    query.message.chat.id,
                    prompt_id,
                    reply_markup=None,
                )
            await query.answer("Filter applied.")
            async with _job_lock:
                await _process_message(bot, state["original_message"], set(state["selected"]))
            return

        media_type = choice.capitalize()
        if media_type in _MEDIA_FILTERS:
            if media_type in state["selected"]:
                state["selected"].remove(media_type)
            else:
                state["selected"].add(media_type)
            # Hide the instruction text as soon as the user makes a
            # selection, while keeping the media buttons available.
            await safe_call(
                bot.edit_message_text,
                query.message.chat.id,
                prompt_id,
                "\u2063",
                reply_markup=_filter_keyboard(key_text, state["selected"]),
            )
        await query.answer()
    except Exception as error:
        print(f"Media filter callback failed: {error!r}")
        try:
            await query.answer("Could not update the filter.", show_alert=True)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Download / upload
# ---------------------------------------------------------------------------
async def handle_private(message, chat_ref, message_id, selected_types=None):
    try:
        source_message = await safe_call(acc.get_messages, chat_ref, message_id)
    except Exception as error:
        print(f"Skipping private post {message_id}: {error!r}")
        return
    if not source_message or getattr(source_message, "empty", False):
        print(f"Skipping missing private post {message_id}")
        return

    message_type = _get_message_type(source_message)
    if selected_types is not None and message_type not in selected_types:
        return

    if message_type == "Text":
        sent = await safe_call(
            bot.send_message,
            message.chat.id,
            source_message.text,
            entities=source_message.entities,
            reply_to_message_id=message.id,
        )
        if AUTO_UPLOAD and TARGET_CHAT_ID:
            target = _target_value()
            if target != message.chat.id:
                await safe_call(bot.copy_message, target, sent.chat.id, sent.id)
        return

    if message_type not in {
        "Document", "Video", "Animation", "Sticker", "Voice", "Audio", "Photo"
    }:
        # Silently skip service messages and posts without downloadable media.
        return

    status_message = await safe_call(
        bot.send_message,
        message.chat.id,
        "⏳ **Preparing download…**",
        reply_to_message_id=message.id,
    )

    download_progress = TransferProgress(status_message, "📥 **DOWNLOADING**")
    upload_progress = TransferProgress(status_message, "📤 **UPLOADING**")
    downloaded_file = None
    thumbnail = None
    sent = None

    try:
        downloaded_file = await safe_call(
            acc.download_media,
            source_message,
            progress=download_progress,
        )
        if not downloaded_file:
            return

        common = {"reply_to_message_id": message.id}
        caption = source_message.caption
        caption_entities = source_message.caption_entities

        if message_type == "Document":
            if source_message.document.thumbs:
                try:
                    thumbnail = await safe_call(
                        acc.download_media,
                        source_message.document.thumbs[0].file_id,
                    )
                except Exception:
                    thumbnail = None
            sent = await safe_call(
                bot.send_document,
                message.chat.id,
                downloaded_file,
                thumb=thumbnail,
                caption=caption,
                caption_entities=caption_entities,
                progress=upload_progress,
                **common,
            )

        elif message_type == "Video":
            if source_message.video.thumbs:
                try:
                    thumbnail = await safe_call(
                        acc.download_media,
                        source_message.video.thumbs[0].file_id,
                    )
                except Exception:
                    thumbnail = None
            sent = await safe_call(
                bot.send_video,
                message.chat.id,
                downloaded_file,
                duration=source_message.video.duration,
                width=source_message.video.width,
                height=source_message.video.height,
                thumb=thumbnail,
                caption=caption,
                caption_entities=caption_entities,
                progress=upload_progress,
                **common,
            )

        elif message_type == "Animation":
            sent = await safe_call(
                bot.send_animation,
                message.chat.id,
                downloaded_file,
                caption=caption,
                caption_entities=caption_entities,
                progress=upload_progress,
                **common,
            )

        elif message_type == "Sticker":
            sent = await safe_call(
                bot.send_sticker, message.chat.id, downloaded_file, **common
            )

        elif message_type == "Voice":
            sent = await safe_call(
                bot.send_voice,
                message.chat.id,
                downloaded_file,
                caption=caption,
                caption_entities=caption_entities,
                progress=upload_progress,
                **common,
            )

        elif message_type == "Audio":
            sent = await safe_call(
                bot.send_audio,
                message.chat.id,
                downloaded_file,
                caption=caption,
                caption_entities=caption_entities,
                progress=upload_progress,
                **common,
            )

        elif message_type == "Photo":
            sent = await safe_call(
                bot.send_photo,
                message.chat.id,
                downloaded_file,
                caption=caption,
                caption_entities=caption_entities,
                progress=upload_progress,
                **common,
            )

        if sent and AUTO_UPLOAD and TARGET_CHAT_ID:
            target = _target_value()
            if target != message.chat.id:
                await safe_call(bot.copy_message, target, sent.chat.id, sent.id)

    finally:
        for path in (thumbnail, downloaded_file):
            if path and isinstance(path, str) and os.path.isfile(path):
                try:
                    os.remove(path)
                except OSError:
                    pass
        try:
            await safe_call(bot.delete_messages, message.chat.id, status_message.id)
        except Exception:
            pass


async def _process_message(client, message, selected_types=None):
    text = message.text or ""

    if _is_private_link(text):
        if acc is None:
            await safe_call(
                bot.send_message,
                message.chat.id,
                "**String Session is not Set**",
                reply_to_message_id=message.id,
            )
            return
        try:
            await safe_call(acc.join_chat, text.strip())
            await safe_call(
                bot.send_message,
                message.chat.id,
                "**Chat Joined**",
                reply_to_message_id=message.id,
            )
        except UserAlreadyParticipant:
            await safe_call(
                bot.send_message,
                message.chat.id,
                "**Chat already Joined**",
                reply_to_message_id=message.id,
            )
        except InviteHashExpired:
            await safe_call(
                bot.send_message,
                message.chat.id,
                "**Invalid Link**",
                reply_to_message_id=message.id,
            )
        except Exception as error:
            await safe_call(
                bot.send_message,
                message.chat.id,
                f"**Error:** __{error}__",
                reply_to_message_id=message.id,
            )
        return

    parsed = _parse_post_link(text)
    if not parsed:
        return

    chat_ref, first_id, last_id, link_kind = parsed

    if link_kind in ("c", "b") and acc is None:
        await safe_call(
            bot.send_message,
            message.chat.id,
            "**String Session is not Set**",
            reply_to_message_id=message.id,
        )
        return

    # Multi-post links first ask which media types should be included.
    if last_id > first_id and selected_types is None:
        # Use a unique callback key because Telegram assigns the prompt message
        # ID only after send_message completes. This avoids sending buttons with
        # a temporary/invalid ID and then relying on a second edit request.
        filter_key = secrets.token_hex(4)
        state_key = (message.chat.id, filter_key)
        _PENDING_FILTERS[state_key] = {
            "owner_id": message.from_user.id,
            "original_message": message,
            "selected": set(),
        }
        try:
            await safe_call(
                bot.send_message,
                message.chat.id,
                "Select the media types to process. You can choose multiple options, "
                "then press **Done**.",
                reply_to_message_id=message.id,
                reply_markup=_filter_keyboard(filter_key, set()),
            )
        except Exception:
            _PENDING_FILTERS.pop(state_key, None)
            raise
        return

    for message_id in range(first_id, last_id + 1):
        try:
            if link_kind in ("c", "b"):
                await handle_private(message, chat_ref, message_id, selected_types)
                continue

            try:
                source_message = await safe_call(bot.get_messages, chat_ref, message_id)
            except UsernameNotOccupied:
                await safe_call(
                    bot.send_message, message.chat.id,
                    "**The username is not occupied by anyone**",
                    reply_to_message_id=message.id,
                )
                return
            except Exception as error:
                print(f"Skipping post {message_id}: {error!r}")
                continue

            if not source_message or getattr(source_message, "empty", False):
                print(f"Skipping missing/deleted post {message_id}")
                continue

            message_type = _get_message_type(source_message)
            if selected_types is not None and message_type not in selected_types:
                continue

            try:
                await _send_copy_to_destinations(
                    source_message.chat.id, source_message.id,
                    message.chat.id, message.id,
                )
            except Exception as copy_error:
                if acc is None:
                    print(f"Public copy failed and no user session is configured: {copy_error!r}")
                    continue
                await handle_private(message, chat_ref, message_id, selected_types)
        except Exception as error:
            print(f"Skipping post {message_id} after error: {error!r}")
            continue


@bot.on_message(filters.text)
async def save(client, message):
    if not message.text or message.text.startswith("/"):
        return
    if await _maintenance_notice(message):
        return
    async with _job_lock:
        try:
            await _process_message(client, message)
        except FloodWait as error:
            wait_seconds = int(getattr(error, "value", getattr(error, "x", 1)))
            await asyncio.sleep(wait_seconds + 1)
            try:
                await _process_message(client, message)
            except Exception as retry_error:
                print(f"Task failed after FloodWait retry: {retry_error!r}")
        except Exception as error:
            print(f"Task failed: {error!r}")
            try:
                await safe_call(
                    bot.send_message,
                    message.chat.id,
                    f"❌ **Task failed:** `{str(error)[:700]}`",
                    reply_to_message_id=message.id,
                )
            except Exception as send_error:
                print(f"Could not report task error: {send_error!r}")


USAGE = """**🈂️ 𝐅𝐨𝐫 𝐏𝐮𝐛𝐥𝐢𝐜 𝐂𝐡𝐚𝐭𝐬 🈂️**
Send a public post link to save its content.

**🈂️ 𝐅𝐨𝐫 𝐏𝐫𝐢𝐯𝐚𝐭𝐞 𝐂𝐡𝐚𝐭𝐬 🈂️**
First send the invite link (if needed), then send the private post link.
The bot's user session must have access to the private group/channel.

**🈂️ 𝐌𝐮𝐥𝐭𝐢 𝐏𝐨𝐬𝐭𝐬 🈂️**
Send a range link, for example:
https://t.me/channelusername/101-110
Choose one or more media types, then press **Done** to start.

**🎬 Video Finder**
Use `/videofind <range-link>` to count video posts and return their message links.
Press **❌ Cancel** to cancel media selection. Deleted or unavailable posts are skipped.

"""


async def main():
    await bot.start()
    print("WZGram bot started.")

    if acc is not None:
        await acc.start()
        print("WZGram user session started.")

    try:
        # Keep the process alive; Heroku terminates the worker on dyno shutdown.
        await asyncio.Event().wait()
    finally:
        if acc is not None:
            await acc.stop()
        await bot.stop()


if __name__ == "__main__":
    asyncio.run(main())
