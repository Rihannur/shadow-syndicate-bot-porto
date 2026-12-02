import asyncio
import io
import math
import os
import re
import sqlite3
import sys
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import discord
from aiohttp import web
from discord import app_commands
from dotenv import load_dotenv
from google import genai
from google.genai import types
from google.genai.errors import APIError
from pypdf import PdfReader
from youtube_transcript_api import YouTubeTranscriptApi

# Pastikan log langsung muncul real-time di Railway tanpa ketahan buffer
for _stream in (sys.stdout, sys.stderr):
    try:
        if hasattr(_stream, "reconfigure"):
            _stream.reconfigure(line_buffering=True)
    except Exception:
        pass

load_dotenv()

DISCORD_TOKEN = os.environ["DISCORD_TOKEN"].strip().strip('"').strip("'")

raw_keys = os.getenv("LLM_API_KEYS") or os.getenv("LLM_API_KEY", "")
LLM_API_KEYS = [
    k.strip().strip('"').strip("'")
    for k in re.split(r"[\s,;]+", raw_keys)
    if k.strip().strip('"').strip("'")
]
if not LLM_API_KEYS:
    raise ValueError("LLM_API_KEYS / LLM_API_KEY belum diisi di file .env!")

LLM_MODEL = os.getenv("LLM_MODEL", "gemini-3.6-flash").strip()
DEFAULT_THINKING = os.getenv("DEFAULT_THINKING", "low").strip().lower()
# Di Railway: pasang Volume (mis. mount ke /data) lalu set DB_PATH=/data/bot.db
DB_PATH = os.getenv("DB_PATH", "data/bot.db").strip()

# Dipakai buat dropdown "pilih model lain" kalau model pilihan lagi nggak bisa dipakai
MODEL_LABELS = {
    "gemini-3.6-flash": "Gemini 3.6 Flash",
    "gemini-3.5-flash-lite": "Gemini 3.5 Flash-Lite",
    "gemini-3.8-flash": "Gemini 3.8 Flash",
    "gemini-4-hydrogen": "Gemini 4 Hydrogen",
}

MODEL_DESCRIPTIONS = {
    "gemini-3.6-flash": "Cepat & stabil",
    "gemini-3.5-flash-lite": "Paling ringan & ngebut",
    "gemini-3.8-flash": "Cepat & cerdas",
    "gemini-4-hydrogen": "Mikir berat / flagship",
}

COOLDOWN_503_SEC = 60
COOLDOWN_429_SEC = 90
COOLDOWN_ERROR_SEC = 300
COOLDOWN_TIMEOUT_SEC = 60
STREAM_CONNECT_TIMEOUT = 10
STREAM_FIRST_CHUNK_TIMEOUT = 10
# Thought part di-skip, jadi selama model mikir belum ada chunk yang keluar.
# Makin tinggi thinking level, makin lama chunk pertama datang.
FIRST_CHUNK_TIMEOUT_BY_EFFORT = {
    "minimal": 10,
    "low": 15,
    "medium": 30,
    "high": 60,
    "xhigh": 90,
}
FIRST_CHUNK_TIMEOUT_AUTO = 30  # thinking "auto" (bawaan model)
FIRST_CHUNK_SEARCH_EXTRA = 15  # tambahan kalau Google Search aktif
STREAM_CHUNK_TIMEOUT = 15
STREAM_EDIT_INTERVAL = 1.0

for idx, key in enumerate(LLM_API_KEYS, start=1):
    prefix = key[:3] if len(key) >= 3 else key
    print(f"[INIT] Key #{idx}: prefix='{prefix}...', panjang={len(key)}")
    if not (key.startswith("AIza") or key.startswith("AQ.")):
        print(
            f"[WARNING] Key #{idx} tidak berawalan 'AIza' atau 'AQ.'. "
            "Pastikan isinya API Key asli dari Google AI Studio dan tanpa tanda kutip!"
        )

genai_clients = [
    genai.Client(
        api_key=key,
        http_options=types.HttpOptions(api_version="v1beta"),
    )
    for key in LLM_API_KEYS
]
current_key_index = 0

# Cache cooldown per (key_index, model_name) -> timestamp monotonic
key_model_cooldowns: dict[tuple[int, str], float] = {}

# Preferensi per user (tersimpan di RAM)
user_models: dict[int, str] = {}
user_thinking: dict[int, str] = {}
user_personas: dict[int, str] = {}
user_search: dict[int, bool] = {}  # Default False

# Memori Hybrid: ("dm", user_id) untuk DM, ("ch", channel_id) untuk channel server
context_histories: dict[tuple[str, int], deque[types.Content]] = {}
context_locks: dict[tuple[str, int], asyncio.Lock] = {}

# Passive channel buffer (gratis di RAM, 0 token saat ngobrol biasa)
channel_recent_msgs: dict[int, deque[str]] = {}

auto_chat_channels: set[int] = set()
background_tasks: set[asyncio.Task] = set()

MAX_HISTORY_TURNS = 8  # 4 pasang percakapan agar memori tetap enteng
MAX_HISTORY_CHARS = 2000
MAX_CHANNEL_BUFFER = 15
MAX_BUFFER_LINE_CHARS = 300
MAX_FILE_BYTES = 8 * 1024 * 1024  # 8 MB

IMAGE_EXT_MIME = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".gif": "image/gif",
    ".heic": "image/heic",
    ".heif": "image/heif",
}

AUDIO_EXT_MIME = {
    ".ogg": "audio/ogg",
    ".oga": "audio/ogg",
    ".opus": "audio/ogg",
    ".mp3": "audio/mp3",
    ".wav": "audio/wav",
    ".aac": "audio/aac",
    ".flac": "audio/flac",
    ".aiff": "audio/aiff",
    ".aif": "audio/aiff",
}

AUDIO_MIME_ALIASES = {
    "audio/mpeg": "audio/mp3",
    "audio/x-wav": "audio/wav",
    "audio/wave": "audio/wav",
    "audio/vnd.wave": "audio/wav",
    "audio/x-flac": "audio/flac",
    "audio/x-aiff": "audio/aiff",
    "audio/x-aac": "audio/aac",
}

GEMINI_AUDIO_MIMES = {"audio/wav", "audio/mp3", "audio/aiff", "audio/aac", "audio/ogg", "audio/flac"}

TEXT_EXTENSIONS = {
    ".txt", ".py", ".js", ".ts", ".jsx", ".tsx", ".json", ".csv", ".md",
    ".html", ".css", ".sql", ".xml", ".yaml", ".yml", ".env", ".log", ".sh",
    ".java", ".cpp", ".c", ".h", ".go", ".rs", ".php", ".rb", ".kt", ".swift",
    ".toml", ".ini", ".cfg", ".svg",
}

YT_REGEX = re.compile(
    r"(?:https?://)?(?:www\.|m\.)?(?:youtube\.com/(?:watch\?v=|shorts/|embed/|live/)|youtu\.be/)([a-zA-Z0-9_-]{11})"
)

URL_REGEX = re.compile(r"https?://[^\s<>\[\]()]+")

AUDIO_DEFAULT_PROMPT = "Dengerin pesan suara ini, lalu tanggapi isinya seperti lagi ngobrol sama pengirimnya."


# ================= DATABASE (SQLite) =================

_db: sqlite3.Connection | None = None
_db_lock = threading.Lock()


def _db_open():
    global _db
    folder = os.path.dirname(DB_PATH)
    if folder:
        os.makedirs(folder, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS user_prefs (
            user_id INTEGER PRIMARY KEY,
            model TEXT,
            thinking TEXT,
            persona TEXT,
            search INTEGER
        );
        CREATE TABLE IF NOT EXISTS autochat (
            channel_id INTEGER PRIMARY KEY
        );
        CREATE TABLE IF NOT EXISTS history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ctx_type TEXT NOT NULL,
            ctx_id INTEGER NOT NULL,
            role TEXT NOT NULL,
            text TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_history_ctx ON history (ctx_type, ctx_id, id);
        CREATE TABLE IF NOT EXISTS reminders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            channel_id INTEGER,
            message TEXT NOT NULL,
            due_ts REAL NOT NULL
        );
        """
    )
    conn.commit()
    _db = conn


def _db_load_all():
    with _db_lock:
        prefs = _db.execute("SELECT user_id, model, thinking, persona, search FROM user_prefs").fetchall()
        channels = [row[0] for row in _db.execute("SELECT channel_id FROM autochat")]
        hist = _db.execute("SELECT ctx_type, ctx_id, role, text FROM history ORDER BY id").fetchall()
        reminders = _db.execute("SELECT id, user_id, channel_id, message, due_ts FROM reminders").fetchall()
    return prefs, channels, hist, reminders


async def db_exec(sql: str, params: tuple = (), *, want_id: bool = False) -> int | None:
    """Tulis ke DB di thread terpisah. Kalau gagal, cukup dilog (bot tetap jalan)."""
    if _db is None:
        return None

    def _run():
        with _db_lock:
            cur = _db.execute(sql, params)
            _db.commit()
            return cur.lastrowid if want_id else None

    try:
        return await asyncio.to_thread(_run)
    except Exception as e:
        print(f"[DB] Gagal tulis: {e}")
        return None


async def db_save_turn(context_key: tuple[str, int], user_text: str, model_text: str):
    if _db is None:
        return
    ctx_type, ctx_id = context_key

    def _run():
        with _db_lock:
            _db.execute(
                "INSERT INTO history (ctx_type, ctx_id, role, text) VALUES (?, ?, 'user', ?)",
                (ctx_type, ctx_id, user_text),
            )
            _db.execute(
                "INSERT INTO history (ctx_type, ctx_id, role, text) VALUES (?, ?, 'model', ?)",
                (ctx_type, ctx_id, model_text),
            )
            _db.execute(
                "DELETE FROM history WHERE ctx_type = ? AND ctx_id = ? AND id NOT IN ("
                "SELECT id FROM history WHERE ctx_type = ? AND ctx_id = ? ORDER BY id DESC LIMIT ?)",
                (ctx_type, ctx_id, ctx_type, ctx_id, MAX_HISTORY_TURNS),
            )
            _db.commit()

    try:
        await asyncio.to_thread(_run)
    except Exception as e:
        print(f"[DB] Gagal simpan riwayat: {e}")


async def save_user_prefs(uid: int):
    search = user_search.get(uid)
    await db_exec(
        "INSERT INTO user_prefs (user_id, model, thinking, persona, search) VALUES (?, ?, ?, ?, ?) "
        "ON CONFLICT(user_id) DO UPDATE SET model = excluded.model, thinking = excluded.thinking, "
        "persona = excluded.persona, search = excluded.search",
        (
            uid,
            user_models.get(uid),
            user_thinking.get(uid),
            user_personas.get(uid),
            None if search is None else int(search),
        ),
    )


async def init_database():
    global _db
    try:
        await asyncio.to_thread(_db_open)
        prefs, channels, hist, reminders = await asyncio.to_thread(_db_load_all)
    except Exception as e:
        _db = None
        print(f"[DB] Gagal buka database ({DB_PATH}), lanjut tanpa penyimpanan permanen: {e}")
        return

    for uid, model, thinking, persona, search in prefs:
        if model:
            user_models[uid] = model
        if thinking:
            user_thinking[uid] = thinking
        if persona:
            user_personas[uid] = persona
        if search is not None:
            user_search[uid] = bool(search)

    auto_chat_channels.update(channels)

    for ctx_type, ctx_id, role, text in hist:
        get_history((ctx_type, ctx_id)).append(
            types.Content(role=role, parts=[types.Part.from_text(text=text)])
        )

    for rid, uid, cid, msg, due_ts in reminders:
        schedule_reminder(rid, uid, cid, msg, due_ts)

    print(
        f"[DB] {DB_PATH}: {len(prefs)} preferensi, {len(channels)} autochat, "
        f"{len(hist)} riwayat, {len(reminders)} reminder dimuat."
    )


def schedule_reminder(rid: int | None, user_id: int, channel_id: int | None, text: str, due_ts: float):
    async def reminder_task():
        await client.wait_until_ready()
        delay = due_ts - time.time()
        if delay > 0:
            await asyncio.sleep(delay)

        reminder_text = f"⏰ <@{user_id}> Pengingat: **{text[:1500]}**"
        if delay < -60:
            reminder_text += "\n*(telat karena bot sempat mati)*"

        delivered = False
        if channel_id:
            try:
                channel = client.get_channel(channel_id) or await client.fetch_channel(channel_id)
                await channel.send(reminder_text)
                delivered = True
            except Exception:
                pass
        if not delivered:
            try:
                user = client.get_user(user_id) or await client.fetch_user(user_id)
                await user.send(reminder_text)
            except Exception:
                pass

        if rid is not None:
            await db_exec("DELETE FROM reminders WHERE id = ?", (rid,))

    task = asyncio.create_task(reminder_task())
    background_tasks.add(task)
    task.add_done_callback(background_tasks.discard)


class ShadowBot(discord.Client):
    def __init__(self):
        intents = discord.Intents.default()
        intents.message_content = True
        super().__init__(intents=intents)
        self.tree = app_commands.CommandTree(self)
        self._health_runner: web.AppRunner | None = None

    async def setup_hook(self):
        await init_database()
        await self.start_health_server()
        try:
            synced = await self.tree.sync()
            print(f"[STARTUP] Berhasil sync {len(synced)} slash command.")
        except Exception as e:
            print(f"[WARNING] Gagal sync slash command: {e}")

    async def start_health_server(self):
        if self._health_runner is not None:
            return

        async def health(_request):
            return web.Response(text="ok")

        app = web.Application()
        app.add_routes([web.get("/", health), web.get("/health", health)])
        runner = web.AppRunner(app)
        await runner.setup()
        port = int(os.getenv("PORT", "10000"))
        await web.TCPSite(runner, "0.0.0.0", port).start()
        self._health_runner = runner
        print(f"[HEALTH] Server aktif di 0.0.0.0:{port}")


client = ShadowBot()
tree = client.tree


def build_context_key(user_id: int, channel_id: int | None, is_dm: bool) -> tuple[str, int]:
    if is_dm or channel_id is None:
        return ("dm", user_id)
    return ("ch", channel_id)


def get_history(context_key: tuple[str, int]) -> deque[types.Content]:
    if context_key not in context_histories:
        context_histories[context_key] = deque(maxlen=MAX_HISTORY_TURNS)
    return context_histories[context_key]


def get_context_lock(context_key: tuple[str, int]) -> asyncio.Lock:
    if context_key not in context_locks:
        context_locks[context_key] = asyncio.Lock()
    return context_locks[context_key]


def record_passive_channel_message(message: discord.Message):
    """Catat chat biasa di channel server ke RAM (tanpa call API)."""
    cid = message.channel.id
    if cid not in channel_recent_msgs:
        channel_recent_msgs[cid] = deque(maxlen=MAX_CHANNEL_BUFFER)

    text = re.sub(r"\s+", " ", message.clean_content or "").strip()
    if message.attachments:
        names = ", ".join(att.filename for att in message.attachments[:3])
        att_info = f"[Lampiran: {names}]"
        text = f"{text} {att_info}".strip() if text else att_info

    if not text:
        return

    if len(text) > MAX_BUFFER_LINE_CHARS:
        text = text[:MAX_BUFFER_LINE_CHARS] + "..."

    author_name = message.author.display_name.replace("[", "(").replace("]", ")")
    channel_recent_msgs[cid].append(f"[{author_name}]: {text}")


def truncate_error(err: Exception, limit: int = 1500) -> str:
    msg = str(err).strip() or repr(err)
    if len(msg) > limit:
        return msg[:limit] + "... [error dipotong]"
    return msg


def split_message(text: str, limit: int = 1900) -> list[str]:
    text = text.strip()
    if not text:
        return ["(Tidak ada respons teks)"]
    if len(text) <= limit:
        return [text]

    chunks: list[str] = []
    while text:
        if len(text) <= limit:
            chunks.append(text)
            break
        split_at = text.rfind("\n", 0, limit)
        if split_at == -1 or split_at < limit // 2:
            split_at = text.rfind(" ", 0, limit)
        if split_at == -1 or split_at < limit // 2:
            split_at = limit
        chunk = text[:split_at].rstrip()
        if chunk:
            chunks.append(chunk)
        text = text[split_at:].lstrip()
    return chunks or ["(Tidak ada respons teks)"]


class DiscordStreamUpdater:
    """Mengelola pengiriman & edit pesan bertahap di Discord saat AI streaming."""

    def __init__(self, send_fn: Callable[..., Awaitable[discord.Message]], owner_id: int | None = None):
        self._send_fn = send_fn
        self.owner_id = owner_id
        self.sent_msgs: list[discord.Message] = []
        self.last_contents: list[str] = []
        self.last_edit = 0.0
        self.stop_event = asyncio.Event()
        self.stop_view: "StopView | None" = None

    async def update(self, full_text: str, force: bool = False):
        now = time.monotonic()
        if not force and self.sent_msgs and (now - self.last_edit < STREAM_EDIT_INTERVAL):
            return

        chunks = split_message(full_text)
        changed = False

        for i, chunk in enumerate(chunks):
            if i < len(self.sent_msgs):
                if chunk != self.last_contents[i]:
                    try:
                        await self.sent_msgs[i].edit(content=chunk)
                        self.last_contents[i] = chunk
                        changed = True
                    except discord.HTTPException:
                        pass
            else:
                is_first = len(self.sent_msgs) == 0
                view = None
                if is_first and self.owner_id is not None:
                    self.stop_view = StopView(self)
                    view = self.stop_view
                try:
                    msg = await self._send_fn(chunk, is_first, view)
                    self.sent_msgs.append(msg)
                    self.last_contents.append(chunk)
                    changed = True
                except discord.HTTPException:
                    if is_first and self.stop_view is not None:
                        self.stop_view.stop()
                        self.stop_view = None

        if force and len(self.sent_msgs) > len(chunks):
            while len(self.sent_msgs) > len(chunks):
                extra_msg = self.sent_msgs.pop()
                self.last_contents.pop()
                try:
                    await extra_msg.delete()
                except discord.HTTPException:
                    pass

        if changed:
            self.last_edit = time.monotonic()

    async def finalize(self, reply_view: discord.ui.View | None):
        """Copot tombol Stop, lalu pasang tombol Regenerate/Hapus di pesan terakhir."""
        had_stop = self.stop_view is not None
        if self.stop_view is not None:
            self.stop_view.stop()
            self.stop_view = None
        if not self.sent_msgs or (reply_view is None and not had_stop):
            return

        first_msg, last_msg = self.sent_msgs[0], self.sent_msgs[-1]
        try:
            if had_stop and first_msg is not last_msg:
                await first_msg.edit(view=None)
            await last_msg.edit(view=reply_view)
            if reply_view is not None:
                reply_view.message = last_msg
        except Exception as e:
            print(f"[UI] Gagal pasang tombol: {e}")


@dataclass
class ChatRequest:
    user_id: int
    channel_id: int | None
    is_dm: bool
    sender_name: str
    prompt_text: str
    attachments: list


async def forget_last_turn(context_key: tuple[str, int], saved_text: str | None) -> bool:
    """Hapus pasangan giliran terakhir dari memori, hanya kalau memang itu jawaban yang dimaksud."""
    if not saved_text:
        return False
    history = get_history(context_key)
    if len(history) < 2 or history[-1].role != "model":
        return False
    last_parts = history[-1].parts or []
    if not last_parts or last_parts[0].text != saved_text:
        return False
    history.pop()
    history.pop()
    await db_exec(
        "DELETE FROM history WHERE id IN ("
        "SELECT id FROM history WHERE ctx_type = ? AND ctx_id = ? ORDER BY id DESC LIMIT 2)",
        context_key,
    )
    return True


class StopView(discord.ui.View):
    """Tombol Stop yang muncul selama jawaban lagi di-stream."""

    def __init__(self, updater: DiscordStreamUpdater):
        super().__init__(timeout=None)
        self._updater = updater

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        owner = self._updater.owner_id
        if owner is not None and interaction.user.id != owner:
            await interaction.response.send_message(
                "Cuma yang nanya yang bisa stop jawaban ini.", ephemeral=True
            )
            return False
        return True

    @discord.ui.button(label="Stop", emoji="⏹️", style=discord.ButtonStyle.danger)
    async def stop_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self._updater.stop_event.set()
        button.disabled = True
        await interaction.response.edit_message(view=self)


class ReplyView(discord.ui.View):
    """Tombol Regenerate & Hapus di pesan terakhir sebuah jawaban."""

    def __init__(self, request: ChatRequest, updater: DiscordStreamUpdater, saved_text: str | None):
        super().__init__(timeout=900)
        self.request = request
        self.updater = updater
        self.saved_text = saved_text
        self.context_key = build_context_key(request.user_id, request.channel_id, request.is_dm)
        self.message: discord.Message | None = None

    def _is_owner(self, interaction: discord.Interaction) -> bool:
        return interaction.user.id == self.request.user_id

    async def on_timeout(self):
        if self.message is not None:
            try:
                await self.message.edit(view=None)
            except Exception:
                pass

    @discord.ui.button(label="Regenerate", emoji="🔄", style=discord.ButtonStyle.secondary)
    async def regenerate_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._is_owner(interaction):
            await interaction.response.send_message(
                "Cuma yang nanya yang bisa regenerate.", ephemeral=True
            )
            return

        self.stop()
        await interaction.response.edit_message(view=None)
        await forget_last_turn(self.context_key, self.saved_text)

        async def send_followup(text: str, _is_first: bool, view: discord.ui.View | None = None) -> discord.Message:
            kwargs = {"view": view} if view is not None else {}
            return await interaction.followup.send(text, wait=True, **kwargs)

        req = self.request
        new_updater = DiscordStreamUpdater(send_followup, owner_id=req.user_id)
        try:
            await handle_ai_request(
                user_id=req.user_id,
                channel_id=req.channel_id,
                is_dm=req.is_dm,
                sender_name=req.sender_name,
                prompt_text=req.prompt_text,
                attachments=req.attachments,
                updater=new_updater,
            )
        except Exception as e:
            await interaction.followup.send(f"Error nih:\n```\n{truncate_error(e)}\n```")

    @discord.ui.button(label="Hapus", emoji="🗑️", style=discord.ButtonStyle.secondary)
    async def delete_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        can_manage = bool(getattr(interaction.permissions, "manage_messages", False))
        if not (self._is_owner(interaction) or can_manage):
            await interaction.response.send_message(
                "Kamu nggak punya izin buat hapus jawaban ini.", ephemeral=True
            )
            return

        self.stop()
        await interaction.response.defer()
        channel = interaction.channel
        for msg in self.updater.sent_msgs:
            try:
                if channel is not None and hasattr(channel, "get_partial_message"):
                    await channel.get_partial_message(msg.id).delete()
                else:
                    await msg.delete()
            except discord.HTTPException:
                try:
                    await msg.delete()
                except discord.HTTPException:
                    pass
        await forget_last_turn(self.context_key, self.saved_text)


class ModelPickerView(discord.ui.View):
    """Pilih model lain secara manual waktu model pilihan lagi nggak bisa dipakai.

    Isinya: dropdown model lain, tombol toggle "Jadikan default", dan tombol "Coba lagi"
    (model yang sama, berguna kalau errornya cuma sesaat).
    """

    def __init__(self, request: ChatRequest, failed_model: str):
        super().__init__(timeout=900)
        self.request = request
        self.failed_model = failed_model
        self.make_default = False
        self.message: discord.Message | None = None
        self.select = discord.ui.Select(
            placeholder="Pilih model lain buat coba lagi...",
            options=[
                discord.SelectOption(
                    label=label,
                    value=value,
                    description=MODEL_DESCRIPTIONS.get(value),
                )
                for value, label in MODEL_LABELS.items()
                if value != failed_model
            ],
            min_values=1,
            max_values=1,
            row=0,
        )
        self.select.callback = self._on_select
        self.add_item(self.select)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.request.user_id:
            await interaction.response.send_message(
                "Cuma yang nanya yang bisa milih model.", ephemeral=True
            )
            return False
        return True

    async def on_timeout(self):
        if self.message is not None:
            try:
                await self.message.edit(view=None)
            except Exception:
                pass

    @discord.ui.button(label="Jadikan default: OFF", emoji="📌", style=discord.ButtonStyle.secondary, row=1)
    async def default_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.make_default = not self.make_default
        button.label = f"Jadikan default: {'ON' if self.make_default else 'OFF'}"
        button.style = discord.ButtonStyle.success if self.make_default else discord.ButtonStyle.secondary
        await interaction.response.edit_message(view=self)

    @discord.ui.button(label="Coba lagi", emoji="🔁", style=discord.ButtonStyle.secondary, row=1)
    async def retry_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._run(interaction, self.failed_model, save_default=False)

    async def _on_select(self, interaction: discord.Interaction):
        await self._run(interaction, self.select.values[0], save_default=self.make_default)

    async def _run(self, interaction: discord.Interaction, chosen: str, *, save_default: bool):
        self.stop()
        await interaction.response.edit_message(view=None)

        if save_default:
            user_models[self.request.user_id] = chosen
            await save_user_prefs(self.request.user_id)
            label = MODEL_LABELS.get(chosen, chosen)
            await interaction.followup.send(
                f"📌 Model default kamu sekarang **{label}** (`{chosen}`).", ephemeral=True
            )

        async def send_followup(text: str, _is_first: bool, view: discord.ui.View | None = None) -> discord.Message:
            kwargs = {"view": view} if view is not None else {}
            return await interaction.followup.send(text, wait=True, **kwargs)

        req = self.request
        new_updater = DiscordStreamUpdater(send_followup, owner_id=req.user_id)
        try:
            await handle_ai_request(
                user_id=req.user_id,
                channel_id=req.channel_id,
                is_dm=req.is_dm,
                sender_name=req.sender_name,
                prompt_text=req.prompt_text,
                attachments=req.attachments,
                updater=new_updater,
                model_override=chosen,
            )
        except Exception as e:
            await interaction.followup.send(f"Error nih:\n```\n{truncate_error(e)}\n```")


def extract_pdf_text(data: bytes) -> str:
    try:
        reader = PdfReader(io.BytesIO(data))
        pages_text: list[str] = []
        for i, page in enumerate(reader.pages):
            txt = page.extract_text() or ""
            if txt.strip():
                pages_text.append(f"--- Halaman {i + 1} ---\n{txt.strip()}")
        full_text = "\n\n".join(pages_text)
        if len(full_text) > 15000:
            return full_text[:15000] + "\n...[Teks PDF dipotong karena terlalu panjang]..."
        return full_text
    except Exception as e:
        return f"[Gagal baca isi PDF (mungkin terenkripsi/rusak): {e}]"


def fetch_youtube_transcript(video_id: str) -> str:
    api = YouTubeTranscriptApi()
    try:
        transcript = api.fetch(video_id, languages=["id", "en", "en-US"])
    except Exception:
        transcript_list = api.list(video_id)
        first_available = next(iter(transcript_list))
        transcript = first_available.fetch()

    full_text = " ".join(snippet.text for snippet in transcript if getattr(snippet, "text", None))
    full_text = re.sub(r"\s+", " ", full_text).strip()
    if len(full_text) > 15000:
        return full_text[:15000] + "... [Transkrip dipotong]"
    return full_text


async def process_attachments(
    attachments: list[discord.Attachment],
) -> tuple[list[types.Part], list[str]]:
    media_parts: list[types.Part] = []
    extracted_texts: list[str] = []

    for att in attachments:
        if att.size > MAX_FILE_BYTES:
            extracted_texts.append(f"[File '{att.filename}' dilewati karena ukuran > 8MB]")
            continue

        ctype = (att.content_type or "").split(";")[0].strip().lower()
        ext = os.path.splitext(att.filename)[1].lower()

        if ext == ".svg" or ctype == "image/svg+xml":
            raw_bytes = await att.read()
            decoded = raw_bytes.decode("utf-8", errors="replace")[:15000]
            extracted_texts.append(f"[Isi File SVG: {att.filename}]\n```xml\n{decoded}\n```")
            continue

        if ctype.startswith("audio/") or ext in AUDIO_EXT_MIME:
            mime_type = AUDIO_MIME_ALIASES.get(ctype, ctype)
            if mime_type not in GEMINI_AUDIO_MIMES:
                mime_type = AUDIO_EXT_MIME.get(ext, mime_type)
            if mime_type not in GEMINI_AUDIO_MIMES:
                extracted_texts.append(
                    f"[Audio '{att.filename}' format '{ctype or ext}' belum didukung. Pakai ogg/mp3/wav/aac/flac/aiff.]"
                )
                continue
            audio_bytes = await att.read()
            media_parts.append(types.Part.from_bytes(data=audio_bytes, mime_type=mime_type))
            continue

        if (ctype.startswith("image/") and ctype != "image/svg+xml") or ext in IMAGE_EXT_MIME:
            mime_type = ctype if ctype.startswith("image/") else IMAGE_EXT_MIME[ext]
            img_bytes = await att.read()
            media_parts.append(types.Part.from_bytes(data=img_bytes, mime_type=mime_type))
            continue

        if ext == ".pdf" or ctype == "application/pdf":
            pdf_bytes = await att.read()
            pdf_text = await asyncio.to_thread(extract_pdf_text, pdf_bytes)
            if pdf_text:
                extracted_texts.append(f"[Isi File PDF: {att.filename}]\n{pdf_text}")
            else:
                extracted_texts.append(
                    f"[PDF '{att.filename}' tidak ada teksnya (kemungkinan hasil scan gambar)]"
                )
            continue

        if ext in TEXT_EXTENSIONS or ctype.startswith("text/") or ctype == "application/json":
            raw_bytes = await att.read()
            decoded = raw_bytes.decode("utf-8", errors="replace")
            if len(decoded) > 15000:
                decoded = decoded[:15000] + "\n...[Isi file dipotong]..."
            extracted_texts.append(f"[Isi File: {att.filename}]\n```\n{decoded}\n```")
            continue

        extracted_texts.append(
            f"[File '{att.filename}' tidak diproses karena format '{ext or ctype or 'unknown'}' belum didukung]"
        )

    return media_parts, extracted_texts


def extract_chunk_info(chunk) -> tuple[str, list[tuple[str, str]], str | None]:
    """Mengambil potongan teks jawaban, sumber grounding, dan finish_reason dari chunk stream."""
    text_pieces: list[str] = []
    sources: list[tuple[str, str]] = []
    finish_reason = None

    candidates = getattr(chunk, "candidates", None) or []
    if candidates:
        cand = candidates[0]
        fr = getattr(cand, "finish_reason", None)
        if fr:
            finish_reason = str(fr)

        content = getattr(cand, "content", None)
        parts = getattr(content, "parts", None) or []
        for part in parts:
            if getattr(part, "thought", False):
                continue
            part_text = getattr(part, "text", None)
            if part_text:
                text_pieces.append(part_text)

        grounding = getattr(cand, "grounding_metadata", None)
        if grounding:
            g_chunks = getattr(grounding, "grounding_chunks", None) or []
            for gc in g_chunks:
                web_info = getattr(gc, "web", None)
                uri = getattr(web_info, "uri", None) if web_info else None
                if uri:
                    title = getattr(web_info, "title", None) or "Sumber"
                    sources.append((uri, title))

    if not text_pieces:
        try:
            fallback_txt = getattr(chunk, "text", None)
            if fallback_txt:
                text_pieces.append(fallback_txt)
        except Exception:
            pass

    return "".join(text_pieces), sources, finish_reason


def normalize_thinking_level(target_model: str, thinking_level: str | None) -> str | None:
    if not thinking_level or thinking_level.lower() == "auto":
        return None
    lvl = thinking_level.lower()
    if lvl == "xhigh" and target_model not in ("gemini-4-hydrogen", "gemini-4-neon"):
        return "high"
    if lvl == "minimal" and target_model in ("gemini-4-hydrogen", "gemini-4-neon", "gemini-3.8-flash"):
        return "low"
    return lvl


def build_config(
    system_instruction: str | None,
    max_tokens: int,
    effort: str | None,
    use_search: bool,
    use_url_context: bool = False,
) -> types.GenerateContentConfig:
    config_kwargs: dict = {
        "max_output_tokens": max_tokens,
    }
    if system_instruction:
        config_kwargs["system_instruction"] = system_instruction
    if effort:
        config_kwargs["thinking_config"] = types.ThinkingConfig(
            thinking_level=effort.upper()
        )
    tools: list[types.Tool] = []
    if use_search:
        tools.append(types.Tool(google_search=types.GoogleSearch()))
    if use_url_context:
        tools.append(types.Tool(url_context=types.UrlContext()))
    if tools:
        config_kwargs["tools"] = tools
    return types.GenerateContentConfig(**config_kwargs)


def make_header(
    used_model: str,
    requested_model: str,
    used_effort: str | None,
    actually_searched: bool,
    url_ctx: bool = False,
) -> str:
    tags = [used_model]
    if used_effort:
        tags.append(f"think: {used_effort}")
    if actually_searched:
        tags.append("google-search")
    if url_ctx:
        tags.append("url-context")
    return f"**[{' | '.join(tags)}]**\n"


def get_first_chunk_timeout(effort: str | None, use_search: bool) -> int:
    base = FIRST_CHUNK_TIMEOUT_BY_EFFORT.get(effort or "", FIRST_CHUNK_TIMEOUT_AUTO)
    base = max(base, STREAM_FIRST_CHUNK_TIMEOUT)
    return base + (FIRST_CHUNK_SEARCH_EXTRA if use_search else 0)


def set_cooldown(key_idx: int, model_name: str, seconds: int):
    key_model_cooldowns[(key_idx, model_name)] = time.monotonic() + seconds


def set_model_cooldown_all_keys(model_name: str, seconds: int):
    until = time.monotonic() + seconds
    for k_idx in range(len(genai_clients)):
        key_model_cooldowns[(k_idx, model_name)] = until


def is_on_cooldown(key_idx: int, model_name: str) -> bool:
    until = key_model_cooldowns.get((key_idx, model_name), 0.0)
    if time.monotonic() < until:
        return True
    key_model_cooldowns.pop((key_idx, model_name), None)
    return False


class ModelUnavailable(Exception):
    """Model pilihan gagal di semua key. Dilempar biar user bisa pilih model lain secara manual."""

    def __init__(self, model: str, last_error: Exception | None = None, retry_after: int | None = None):
        self.model = model
        self.last_error = last_error
        self.retry_after = retry_after
        super().__init__(f"{model} nggak bisa dipakai: {last_error or 'cooldown'}")

    @property
    def reason(self) -> str:
        if self.retry_after is not None:
            return f"lagi istirahat ±{self.retry_after} detik setelah kena limit/error"
        err = self.last_error
        code = getattr(err, "code", None)
        if code == 429:
            return "kena limit / kuota habis di semua key"
        if code in (500, 502, 503, 504):
            return "lagi overload"
        if code in (401, 403, 404):
            return f"nggak bisa diakses (HTTP {code})"
        if isinstance(err, TimeoutError):
            return "nggak merespons (timeout)"
        return "lagi bermasalah"


async def stream_gemini_reply(
    model: str,
    system_instruction: str | None,
    contents: list[types.Content],
    updater: DiscordStreamUpdater,
    max_tokens: int = 16384,
    thinking_level: str | None = None,
    use_search: bool = False,
    use_url_context: bool = False,
) -> tuple[str, str, bool]:
    """Streaming ke Gemini dengan timeout, cooldown 503/429, dan auto-rotate key.

    Nggak ada auto fallback model: kalau semua key gagal buat model ini, lempar ModelUnavailable
    supaya user bisa milih model lain sendiri lewat dropdown.
    """
    global current_key_index
    total_keys = len(genai_clients)
    last_error: Exception | None = None

    # Semua key lagi cooldown buat model ini: jangan buang call, langsung tawarin ganti model
    if all(is_on_cooldown(i, model) for i in range(total_keys)):
        left = min(key_model_cooldowns.get((i, model), 0.0) for i in range(total_keys)) - time.monotonic()
        raise ModelUnavailable(model, None, retry_after=max(1, int(left)))

    target_model = model

    effort = normalize_thinking_level(target_model, thinking_level)
    skip_remaining_keys = False

    for attempt in range(total_keys):
        if skip_remaining_keys:
            break

        idx = (current_key_index + attempt) % total_keys
        if is_on_cooldown(idx, target_model):
            continue

        active_client = genai_clients[idx]
        active_search = use_search
        active_urlctx = use_url_context
        active_effort = effort

        for _sub_try in range(3):
            try:
                config = build_config(
                    system_instruction=system_instruction,
                    max_tokens=max_tokens,
                    effort=active_effort,
                    use_search=active_search,
                    use_url_context=active_urlctx,
                )
            except Exception as e:
                if active_effort:
                    print(f"[RETRY] {target_model} | thinking '{active_effort}' ditolak SDK ({type(e).__name__}). Ulangi tanpa thinking_config.")
                    active_effort = None
                    continue
                raise
            header = make_header(target_model, model, active_effort, active_search, active_urlctx)
            first_timeout = get_first_chunk_timeout(active_effort, active_search)
            text_parts: list[str] = []
            seen_urls: set[str] = set()
            sources: list[str] = []
            finish_reason: str | None = None
            sent_any_text = False
            stopped = False
            stream_iter = None

            try:
                response_stream = await asyncio.wait_for(
                    active_client.aio.models.generate_content_stream(
                        model=target_model,
                        contents=contents,
                        config=config,
                    ),
                    timeout=max(STREAM_CONNECT_TIMEOUT, first_timeout),
                )
                stream_iter = aiter(response_stream)

                while True:
                    chunk_timeout = (
                        STREAM_CHUNK_TIMEOUT if sent_any_text else first_timeout
                    )
                    try:
                        chunk = await asyncio.wait_for(
                            anext(stream_iter),
                            timeout=chunk_timeout,
                        )
                    except StopAsyncIteration:
                        break

                    chunk_txt, chunk_sources, fr = extract_chunk_info(chunk)
                    if fr:
                        finish_reason = fr
                    for uri, title in chunk_sources:
                        if uri not in seen_urls and len(sources) < 3:
                            seen_urls.add(uri)
                            sources.append(f"- [{title}](<{uri}>)")
                    if chunk_txt:
                        text_parts.append(chunk_txt)
                        current_txt = "".join(text_parts)
                        if current_txt.strip():
                            sent_any_text = True
                            await updater.update(header + current_txt + " ▌", force=False)

                    if updater.stop_event.is_set():
                        stopped = True
                        break

                if stopped:
                    partial = "".join(text_parts).strip()
                    await updater.update(header + partial + "\n\n*(Dihentikan)*", force=True)
                    return partial, target_model, False

                current_key_index = idx
                answer_text = "".join(text_parts).strip()

                if not answer_text:
                    reason_str = finish_reason or "UNKNOWN"
                    if "SAFETY" in reason_str.upper():
                        answer_text = "(Jawaban diblokir oleh filter keamanan Gemini.)"
                    elif "MAX_TOKENS" in reason_str.upper():
                        answer_text = "(Jawaban kepotong karena batas token habis.)"
                    else:
                        answer_text = f"(Model tidak balikin teks jawaban. Status: {reason_str})"

                final_display = answer_text
                if sources and active_search:
                    final_display += "\n\n**Sumber Google:**\n" + "\n".join(sources)

                await updater.update(header + final_display, force=True)
                return answer_text, target_model, True

            except TimeoutError as e:
                if sent_any_text:
                    partial = "".join(text_parts).strip()
                    await updater.update(
                        header + partial + "\n\n*(Stream terhenti karena timeout)*",
                        force=True,
                    )
                    return partial, target_model, False

                print(
                    f"[TIMEOUT] {target_model} > {first_timeout}s tanpa respons. "
                    f"Model di-skip {COOLDOWN_TIMEOUT_SEC}s."
                )
                last_error = e
                set_model_cooldown_all_keys(target_model, COOLDOWN_TIMEOUT_SEC)
                skip_remaining_keys = True
                break

            except APIError as e:
                if sent_any_text:
                    partial = "".join(text_parts).strip()
                    await updater.update(
                        header + partial + "\n\n*(Stream terputus di tengah jalan)*",
                        force=True,
                    )
                    return partial, target_model, False

                code = getattr(e, "code", None)
                msg = str(e).lower()
                last_error = e

                if code == 400 and any(k in msg for k in ("api key", "api_key", "expired")):
                    print(f"[ROTATE] {target_model} | Key #{idx + 1} HTTP 400 (API Key invalid). Cooldown {COOLDOWN_ERROR_SEC}s...")
                    set_cooldown(idx, target_model, COOLDOWN_ERROR_SEC)
                    break

                tool_related = any(k in msg for k in ("search", "grounding", "tool", "url"))
                if (active_search or active_urlctx) and code in (400, 429) and tool_related:
                    print(f"[RETRY] {target_model} | Matiin google_search/url_context (HTTP {code}) dan ulangi...")
                    active_search = False
                    active_urlctx = False
                    continue

                if code == 400 and active_effort and "thinking" in msg:
                    print(f"[RETRY] {target_model} | Matiin thinking_config karena parameter tidak didukung.")
                    active_effort = None
                    continue

                if code == 429:
                    print(f"[ROTATE] {target_model} | Key #{idx + 1} limit 429. Cooldown {COOLDOWN_429_SEC}s...")
                    set_cooldown(idx, target_model, COOLDOWN_429_SEC)
                    break

                if code in (401, 403, 404):
                    print(f"[ROTATE] {target_model} | Key #{idx + 1} HTTP {code}. Cooldown {COOLDOWN_ERROR_SEC}s...")
                    set_cooldown(idx, target_model, COOLDOWN_ERROR_SEC)
                    break

                if code in (500, 502, 503, 504):
                    print(f"[MODEL-OVERLOAD] {target_model} error HTTP {code}. Model di-skip {COOLDOWN_503_SEC}s.")
                    set_model_cooldown_all_keys(target_model, COOLDOWN_503_SEC)
                    skip_remaining_keys = True
                    break

                raise e

            except Exception as e:
                if sent_any_text:
                    partial = "".join(text_parts).strip()
                    await updater.update(
                        header + partial + "\n\n*(Stream terputus di tengah jalan)*",
                        force=True,
                    )
                    return partial, target_model, False

                print(f"[ERROR] {target_model} | Key #{idx + 1}: {e}")
                last_error = e
                break

            finally:
                if stream_iter is not None and hasattr(stream_iter, "aclose"):
                    try:
                        await stream_iter.aclose()
                    except Exception:
                        pass

    if not skip_remaining_keys:
        print(f"[FALLBACK] Semua key gagal untuk {target_model}. Nunggu user pilih model lain.")

    raise ModelUnavailable(model, last_error)


def sanitize_history_items(items: list[types.Content]) -> list[types.Content]:
    cleaned: list[types.Content] = []
    for item in items:
        if not cleaned:
            if item.role == "user":
                cleaned.append(item)
        elif item.role != cleaned[-1].role:
            cleaned.append(item)
    if cleaned and cleaned[-1].role == "user":
        cleaned.pop()
    return cleaned


async def handle_ai_request(
    user_id: int,
    channel_id: int | None,
    is_dm: bool,
    sender_name: str,
    prompt_text: str,
    attachments: list[discord.Attachment],
    updater: DiscordStreamUpdater,
    model_override: str | None = None,
):
    context_key = build_context_key(user_id, channel_id, is_dm)
    lock = get_context_lock(context_key)

    async with lock:
        model_aktif = model_override or user_models.get(user_id, LLM_MODEL)
        thinking_aktif = user_thinking.get(user_id, DEFAULT_THINKING)
        persona_aktif = user_personas.get(user_id)
        search_aktif = user_search.get(user_id, False)
        history = get_history(context_key)

        media_parts, extracted_texts = await process_attachments(attachments)

        yt_match = YT_REGEX.search(prompt_text)
        if yt_match:
            video_id = yt_match.group(1)
            try:
                yt_text = await asyncio.to_thread(fetch_youtube_transcript, video_id)
                if yt_text:
                    extracted_texts.append(f"[Transkrip Video YouTube (ID: {video_id})]\n{yt_text}")
                else:
                    extracted_texts.append(f"[Info: Video YouTube {video_id} subtitlenya kosong]")
            except Exception:
                extracted_texts.append(
                    f"[Info: Video YouTube {video_id} tidak punya subtitle/transkrip publik]"
                )

        use_url_context = any(not YT_REGEX.search(u) for u in URL_REGEX.findall(prompt_text))

        combined_text = prompt_text.strip()
        if extracted_texts:
            extra_block = "\n\n".join(extracted_texts)
            combined_text = f"{combined_text}\n\n{extra_block}".strip()

        if not combined_text and media_parts:
            has_audio = any(
                (getattr(getattr(p, "inline_data", None), "mime_type", "") or "").startswith("audio/")
                for p in media_parts
            )
            combined_text = AUDIO_DEFAULT_PROMPT if has_audio else "Tolong jelasin atau analisis gambar ini."
        elif not combined_text:
            combined_text = "Halo!"

        clean_sender = sender_name.replace("[", "(").replace("]", ")")
        if is_dm:
            prompt_for_model = combined_text
            history_user_text = combined_text
        else:
            history_user_text = f"[{clean_sender}]: {combined_text}"
            recent_lines = list(channel_recent_msgs.get(channel_id or 0, ()))
            if recent_lines:
                buffer_block = "\n".join(recent_lines)
                prompt_for_model = (
                    f"[Obrolan terbaru di channel ini sebelum pesan di bawah]:\n{buffer_block}\n\n"
                    f"[Pesan untuk kamu dari {clean_sender}]:\n{combined_text}"
                )
            else:
                prompt_for_model = history_user_text

        contents: list[types.Content] = sanitize_history_items(list(history))
        current_parts = [types.Part.from_text(text=prompt_for_model)] + media_parts
        contents.append(types.Content(role="user", parts=current_parts))

        saved_text: str | None = None
        reply_view: discord.ui.View | None = None
        request = ChatRequest(
            user_id=user_id,
            channel_id=channel_id,
            is_dm=is_dm,
            sender_name=sender_name,
            prompt_text=prompt_text,
            attachments=list(attachments),
        )
        try:
            answer_text, _used_model, completed = await stream_gemini_reply(
                model=model_aktif,
                system_instruction=persona_aktif,
                contents=contents,
                updater=updater,
                max_tokens=16384,
                thinking_level=thinking_aktif,
                use_search=search_aktif,
                use_url_context=use_url_context,
            )

            if completed and answer_text and not answer_text.startswith("(Model tidak balikin"):
                user_saved = history_user_text[:MAX_HISTORY_CHARS]
                saved_text = answer_text[:MAX_HISTORY_CHARS]
                history.append(types.Content(role="user", parts=[types.Part.from_text(text=user_saved)]))
                history.append(types.Content(role="model", parts=[types.Part.from_text(text=saved_text)]))
                await db_save_turn(context_key, user_saved, saved_text)

            reply_view = ReplyView(request, updater, saved_text)
        except ModelUnavailable as e:
            label = MODEL_LABELS.get(e.model, e.model)
            reply_view = ModelPickerView(request, e.model)
            await updater.update(
                f"⚠️ **{label}** {e.reason}. Pilih model lain di bawah (sekali pakai, atau nyalain **Jadikan default** biar permanen):",
                force=True,
            )
        finally:
            await updater.finalize(reply_view)


# ================= SLASH COMMANDS =================

@tree.command(name="tanya", description="Tanya atau kirim file/gambar ke Gemini")
@app_commands.describe(
    pesan="Pertanyaan atau perintah kamu (opsional kalau kirim lampiran)",
    lampiran="Opsional: gambar, PDF, atau file kode/teks",
)
async def tanya(
    interaction: discord.Interaction,
    pesan: str | None = None,
    lampiran: discord.Attachment | None = None,
):
    prompt = (pesan or "").strip()
    if not prompt and lampiran is None:
        await interaction.response.send_message(
            "Isi `pesan` atau lampirin file dulu ya.",
            ephemeral=True,
        )
        return

    await interaction.response.defer()
    atts = [lampiran] if lampiran else []
    is_dm = interaction.guild is None

    async def send_followup(text: str, _is_first: bool, view: discord.ui.View | None = None) -> discord.Message:
        kwargs = {"view": view} if view is not None else {}
        return await interaction.followup.send(text, wait=True, **kwargs)

    updater = DiscordStreamUpdater(send_followup, owner_id=interaction.user.id)
    try:
        await handle_ai_request(
            user_id=interaction.user.id,
            channel_id=interaction.channel_id,
            is_dm=is_dm,
            sender_name=interaction.user.display_name,
            prompt_text=prompt,
            attachments=atts,
            updater=updater,
        )
    except Exception as e:
        await interaction.followup.send(f"Error nih:\n```\n{truncate_error(e)}\n```")


@tree.command(name="model", description="Pilih model Gemini yang mau dipakai")
@app_commands.describe(model="Pilih model dari daftar")
@app_commands.choices(
    model=[
        app_commands.Choice(name="Gemini 3.6 Flash (Cepat & Stabil - Default)", value="gemini-3.6-flash"),
        app_commands.Choice(name="Gemini 3.5 Flash-Lite (Paling Ringan & Ngebut)", value="gemini-3.5-flash-lite"),
        app_commands.Choice(name="Gemini 3.8 Flash (Cepat & Cerdas)", value="gemini-3.8-flash"),
        app_commands.Choice(name="Gemini 4 Hydrogen (Mikir Berat / Flagship)", value="gemini-4-hydrogen"),
    ]
)
async def set_model(interaction: discord.Interaction, model: app_commands.Choice[str]):
    user_models[interaction.user.id] = model.value
    await save_user_prefs(interaction.user.id)
    await interaction.response.send_message(
        f"Model kamu sekarang diganti ke **{model.name}** (`{model.value}`)."
    )


@tree.command(name="thinking", description="Atur kedalaman mikir AI (Thinking Level)")
@app_commands.describe(level="Pilih seberapa dalam AI mikir sebelum jawab")
@app_commands.choices(
    level=[
        app_commands.Choice(name="Low (Cepat & Hemat Token - Default)", value="low"),
        app_commands.Choice(name="Auto (Ikut Bawaan Model)", value="auto"),
        app_commands.Choice(name="Minimal (Paling Cepat - 3.6 Flash & 3.5 Lite)", value="minimal"),
        app_commands.Choice(name="Medium (Seimbang)", value="medium"),
        app_commands.Choice(name="High (Mikir Dalam / Teliti)", value="high"),
        app_commands.Choice(name="X-High (Maksimal - Khusus Hydrogen)", value="xhigh"),
    ]
)
async def set_thinking(interaction: discord.Interaction, level: app_commands.Choice[str]):
    user_thinking[interaction.user.id] = level.value
    await save_user_prefs(interaction.user.id)
    await interaction.response.send_message(
        f"Thinking level kamu diatur ke **{level.name}** (`{level.value}`)."
    )


@tree.command(name="search", description="Nyalain atau matiin Google Search Grounding")
@app_commands.describe(mode="Pilih ON atau OFF")
@app_commands.choices(
    mode=[
        app_commands.Choice(name="ON (Aktif)", value="on"),
        app_commands.Choice(name="OFF (Mati)", value="off"),
    ]
)
async def toggle_search(interaction: discord.Interaction, mode: app_commands.Choice[str]):
    aktif = mode.value == "on"
    user_search[interaction.user.id] = aktif
    await save_user_prefs(interaction.user.id)
    status = "AKTIF (ON)" if aktif else "MATI (OFF)"
    await interaction.response.send_message(f"Google Search Grounding sekarang **{status}**.")


@tree.command(name="autochat", description="Toggle mode chat otomatis tanpa mention di channel ini")
@app_commands.default_permissions(manage_channels=True)
async def toggle_autochat(interaction: discord.Interaction):
    if interaction.guild is None:
        await interaction.response.send_message("Kalau di DM, bot udah otomatis balas tanpa mention kok.")
        return
    if not interaction.permissions.manage_channels:
        await interaction.response.send_message(
            "Cuma yang punya izin **Manage Channels** yang bisa ubah Auto-Chat.",
            ephemeral=True,
        )
        return
    cid = interaction.channel_id
    if cid is None:
        await interaction.response.send_message("Channel nggak kedeteksi.")
        return
    if cid in auto_chat_channels:
        auto_chat_channels.remove(cid)
        await db_exec("DELETE FROM autochat WHERE channel_id = ?", (cid,))
        await interaction.response.send_message(
            "Mode **Auto-Chat OFF** di channel ini. Mention `@Bot` aja kalau mau ngobrol."
        )
    else:
        auto_chat_channels.add(cid)
        await db_exec("INSERT OR IGNORE INTO autochat (channel_id) VALUES (?)", (cid,))
        await interaction.response.send_message(
            "Mode **Auto-Chat ON** di channel ini! Semua chat di sini langsung dibalas bot."
        )


@tree.command(name="persona", description="Ubah gaya bicara / karakter AI khusus buat kamu")
@app_commands.describe(gaya="Contoh: Asisten coding Python senior. Kosongin untuk hapus persona.")
async def set_persona(interaction: discord.Interaction, gaya: str | None = None):
    if not gaya or gaya.strip().lower() in ("default", "reset"):
        user_personas.pop(interaction.user.id, None)
        await save_user_prefs(interaction.user.id)
        await interaction.response.send_message("Persona dihapus (sekarang balik normal tanpa instruksi khusus).")
    else:
        user_personas[interaction.user.id] = gaya.strip()
        await save_user_prefs(interaction.user.id)
        await interaction.response.send_message(f"Persona diatur ke:\n> {gaya.strip()[:1500]}")


@tree.command(name="reset", description="Hapus riwayat obrolan di DM atau channel ini")
async def reset_memory(interaction: discord.Interaction):
    is_dm = interaction.guild is None
    context_key = build_context_key(interaction.user.id, interaction.channel_id, is_dm)
    context_histories.pop(context_key, None)
    await db_exec("DELETE FROM history WHERE ctx_type = ? AND ctx_id = ?", context_key)
    if not is_dm and interaction.channel_id is not None:
        channel_recent_msgs.pop(interaction.channel_id, None)
        await interaction.response.send_message(
            "Memori obrolan & catatan chat di channel ini udah dibersihin! Yuk mulai topik baru."
        )
    else:
        await interaction.response.send_message("Memori obrolan DM kamu udah dibersihin! Yuk mulai topik baru.")


@tree.command(name="ingatkan", description="Pasang pengingat / timer (contoh: 15m, 2j, 30d)")
@app_commands.describe(
    waktu="Format: angka + d (detik) / m (menit) / j (jam). Contoh: 15m",
    pesan="Isi pengingat",
)
async def remind_me(interaction: discord.Interaction, waktu: str, pesan: str):
    match = re.fullmatch(r"(\d+)\s*([dmjsh])", waktu.strip().lower())
    if not match:
        await interaction.response.send_message(
            "Format waktunya salah nih. Contoh yang bener: `30d` (30 detik), `15m` (15 menit), atau `2j` (2 jam)."
        )
        return

    amount = int(match.group(1))
    unit = match.group(2)
    multiplier = {"d": 1, "s": 1, "m": 60, "j": 3600, "h": 3600}[unit]
    seconds = amount * multiplier

    if seconds <= 0 or seconds > 86400:
        await interaction.response.send_message("Durasinya minimal 1 detik dan maksimal 24 jam ya.")
        return

    await interaction.response.send_message(
        f"Oke, nanti diingetin dalam **{waktu}** buat: *{pesan[:1000]}*"
    )

    due_ts = time.time() + seconds
    rid = await db_exec(
        "INSERT INTO reminders (user_id, channel_id, message, due_ts) VALUES (?, ?, ?, ?)",
        (interaction.user.id, interaction.channel_id, pesan[:1500], due_ts),
        want_id=True,
    )
    schedule_reminder(rid, interaction.user.id, interaction.channel_id, pesan, due_ts)


@tree.command(name="status", description="Cek status bot, API key aktif, dan ping server")
async def bot_status(interaction: discord.Interaction):
    uid = interaction.user.id
    is_dm = interaction.guild is None
    context_key = build_context_key(uid, interaction.channel_id, is_dm)
    model_aktif = user_models.get(uid, LLM_MODEL)
    thinking_aktif = user_thinking.get(uid, DEFAULT_THINKING)
    search_aktif = "ON (Google Grounding)" if user_search.get(uid, False) else "OFF"
    mem_count = len(get_history(context_key)) // 2
    mode_memori = "DM (Privat)" if is_dm else "Channel Server (Hybrid / Grup)"
    buffer_info = (
        f"\n- **Buffer Chat Channel:** {len(channel_recent_msgs.get(interaction.channel_id or 0, ()))}"
        f"/{MAX_CHANNEL_BUFFER} pesan"
        if not is_dm
        else ""
    )
    now = time.monotonic()
    active_cooldowns = sum(1 for until in key_model_cooldowns.values() if until > now)
    latency_val = client.latency
    ping_str = "Menghitung..." if math.isnan(latency_val) else f"{round(latency_val * 1000)} ms"

    await interaction.response.send_message(
        f"**Status Shadow Syndicate Bot (Native Google GenAI)**\n"
        f"- **API Key Aktif:** Key #{current_key_index + 1} dari {len(genai_clients)} key\n"
        f"- **Model Pilihanmu:** `{model_aktif}`\n"
        f"- **Thinking Level:** `{thinking_aktif}`\n"
        f"- **Google Search:** `{search_aktif}`\n"
        f"- **Mode Memori:** {mode_memori}\n"
        f"- **Memori Obrolan:** {mem_count}/{MAX_HISTORY_TURNS // 2} percakapan tersimpan{buffer_info}\n"
        f"- **Key/Model Cooldown:** {active_cooldowns} sedang istirahat\n"
        f"- **Auto-Chat Channel:** {len(auto_chat_channels)} channel aktif\n"
        f"- **Ping Server:** {ping_str}"
    )


# ================= NATURAL CHAT (DM, MENTION, AUTO-CHAT) =================

@client.event
async def on_message(message: discord.Message):
    if message.author.bot or client.user is None:
        return

    is_dm = isinstance(message.channel, discord.DMChannel)
    is_mentioned = client.user in message.mentions
    is_autochat = message.channel.id in auto_chat_channels

    # Kalau chat biasa di server (tidak mention & autochat OFF), catat ke RAM lokal saja
    if not (is_dm or is_mentioned or is_autochat):
        if message.guild is not None:
            record_passive_channel_message(message)
        return

    clean_text = message.content
    if is_mentioned:
        clean_text = re.sub(rf"<@!?{client.user.id}>", "", clean_text).strip()

    if not clean_text and not message.attachments:
        await message.reply("Iya? Langsung ketik pesan atau kirim gambar/PDF aja.")
        return

    async def send_chat(text: str, is_first: bool, view: discord.ui.View | None = None) -> discord.Message:
        kwargs = {"view": view} if view is not None else {}
        if is_first:
            return await message.reply(text, **kwargs)
        return await message.channel.send(text, **kwargs)

    updater = DiscordStreamUpdater(send_chat, owner_id=message.author.id)

    async with message.channel.typing():
        try:
            await handle_ai_request(
                user_id=message.author.id,
                channel_id=message.channel.id,
                is_dm=is_dm,
                sender_name=message.author.display_name,
                prompt_text=clean_text,
                attachments=message.attachments,
                updater=updater,
            )
        except Exception as e:
            await message.reply(f"Error nih:\n```\n{truncate_error(e)}\n```")


@client.event
async def on_ready():
    print(f"Login sebagai {client.user} (Loaded {len(genai_clients)} Native Google API Keys)")


client.run(DISCORD_TOKEN)
