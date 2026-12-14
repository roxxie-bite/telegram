import random
import os
import sys
import re
import threading
import asyncio
import logging
import requests
import time
import json
import html
import base64
import mimetypes
from urllib.parse import quote_plus
from datetime import datetime, timezone, timedelta
from bs4 import BeautifulSoup
from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import Command
from aiogram.types import Message, BufferedInputFile
from aiogram.types import InlineQuery, InlineQueryResultArticle, InputTextMessageContent, InlineKeyboardMarkup, InlineKeyboardButton, CallbackQuery, ChosenInlineResult
from nexus_mods import router as nexus_router, init_nexus, start_nexus_watcher
from sticker_mod import router as sticker_router



# === РУЧНАЯ ЗАГРУЗКА .env (без python-dotenv) ===
_env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")

if os.path.exists(_env_path):
    with open(_env_path, 'r', encoding='utf-8-sig') as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith('#') and '=' in line:
                key, value = line.split('=', 1)
                key = key.strip()
                value = value.strip().strip('"').strip("'")
                os.environ[key] = value



# ================= НАСТРОЙКИ =================
BOT_TOKEN = os.getenv("BOT_TOKEN")
OWNER_ID = os.getenv("OWNER_ID")
STOP_PASSWORD = os.getenv("STOP_PASSWORD", "stop123")
MIN_DAYS_ENV = os.getenv("MIN_DAYS")
LOG_BOT_TOKEN = os.getenv("LOG_BOT_TOKEN")
LOG_CHAT_ID = os.getenv("LOG_CHAT_ID")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
SITE_BASE = "https://lynther.sytes.net"

EXTRA_ALLOWED_AI_USERS = {
    8371541704,
    5802195555  # gvno
}


def is_user_allowed(user_id: int, allowed_set: set) -> bool:
    """Проверяет, есть ли пользователь в списке разрешённых"""
    return user_id in allowed_set

# ================= FREELLM API =================
FREELLMAPI_API_KEY = os.getenv("FREELLMAPI_API_KEY")
FREELLMAPI_BASE_URL = os.getenv("FREELLMAPI_BASE_URL", "http://localhost:3001/v1").rstrip("/")
FREELLMAPI_AUDIO_SPEECH_URL = FREELLMAPI_BASE_URL + "/audio/speech"
FREELLMAPI_AUDIO_TRANSCRIPT_URL = FREELLMAPI_BASE_URL + "/audio/transcriptions"
FREELLMAPI_CHAT_URL = FREELLMAPI_BASE_URL + "/chat/completions"
FREELLMAPI_MODELS_URL = FREELLMAPI_BASE_URL + "/models"

# Повторные попытки AI при временной ошибке API
AI_MAX_RETRIES = 3
AI_RETRY_DELAYS = (1.5, 3.0, 5.0)

# ================= AI МОДЕЛИ (КАТАЛОГ FREELLM API) =================
# FreeLLM API поддерживает "auto" для авто-роутинга, а также конкретные модели.
# Имена взяты из актуального каталога free-tier моделей.
STATIC_AI_MODELS = {
    "auto": {
        "name": "auto",
        "display": "🎲 Auto (FreeLLM Router)",
        "desc": "Авто-выбор лучшей доступной бесплатной модели",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "gemini-2.5-flash": {
        "name": "gemini-2.5-flash",
        "display": "🚀 Gemini 2.5 Flash",
        "desc": "Google, быстрая и умная модель",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "gemini-2.5-pro": {
        "name": "gemini-2.5-pro",
        "display": "✨ Gemini 2.5 Pro",
        "desc": "Google, флагманская модель",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "gpt-4o": {
        "name": "gpt-4o",
        "display": "🤖 GPT-4o",
        "desc": "OpenAI через GitHub Models",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "gpt-4.1": {
        "name": "gpt-4.1",
        "display": "🤖 GPT-4.1",
        "desc": "OpenAI через GitHub Models",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "llama-3.3-70b": {
        "name": "llama-3.3-70b",
        "display": "🦙 Llama 3.3 70B",
        "desc": "Meta через Groq/Cerebras/NV",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "llama-4-scout": {
        "name": "llama-4-scout",
        "display": "🦙 Llama 4 Scout",
        "desc": "Meta через Groq",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "qwen3-235b": {
        "name": "qwen3-235b",
        "display": "🔥 Qwen3 235B",
        "desc": "Alibaba через Cerebras",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "qwen3-coder-480b": {
        "name": "qwen3-coder-480b",
        "display": "👨‍💻 Qwen3 Coder 480B",
        "desc": "Кодерская модель через OpenRouter",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "qwen3-32b": {
        "name": "qwen3-32b",
        "display": "👨‍💻 Qwen3 32B",
        "desc": "Быстрая модель через Groq",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "mistral-large-3": {
        "name": "mistral-large-3",
        "display": "🌬️ Mistral Large 3",
        "desc": "Флагман Mistral",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "codestral": {
        "name": "codestral",
        "display": "💻 Codestral",
        "desc": "Mistral, специализирована на коде",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "devstral": {
        "name": "devstral",
        "display": "💻 Devstral",
        "desc": "Mistral, для разработки",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "gpt-oss-120b": {
        "name": "gpt-oss-120b",
        "display": "🔓 GPT-OSS 120B",
        "desc": "Open-source GPT через Groq/Cloudflare",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "gpt-oss-20b": {
        "name": "gpt-oss-20b",
        "display": "🔓 GPT-OSS 20B",
        "desc": "Лёгкая версия через Groq",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "nemotron-3-super-120b": {
        "name": "nemotron-3-super-120b",
        "display": "🎮 Nemotron 3 Super 120B",
        "desc": "NVIDIA",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "nemotron-3-nano-30b": {
        "name": "nemotron-3-nano-30b",
        "display": "🎮 Nemotron 3 Nano 30B",
        "desc": "NVIDIA / OpenRouter",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "glm-4.7-flash": {
        "name": "glm-4.7-flash",
        "display": "⚡ GLM-4.7 Flash",
        "desc": "Zhipu (Z.ai) / Cloudflare",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "glm-4.5-air": {
        "name": "glm-4.5-air",
        "display": "🎈 GLM-4.5 Air",
        "desc": "Zhipu (Z.ai)",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "deepseek-r1": {
        "name": "deepseek-r1",
        "display": "🔬 DeepSeek R1",
        "desc": "Рассуждающая модель",
        "temp": 0.7,
        "max_tokens": 8192
    },
    "claude-sonnet-4-5": {
        "name": "claude-sonnet-4-5",
        "display": "🧠 Claude Sonnet 4.5",
        "desc": "Anthropic через FreeLLM proxy",
        "temp": 0.7,
        "max_tokens": 8192
    },
}

# Динамический каталог (загружается из FreeLLM API)
AVAILABLE_AI_MODELS = STATIC_AI_MODELS.copy()


DEFAULT_AI_MODEL = "auto"

BASE_URL = SITE_BASE + "/?p=lora"
DEFAULT_MIN_DAYS = int(MIN_DAYS_ENV) if MIN_DAYS_ENV and MIN_DAYS_ENV.isdigit() else 0
DEFAULT_TAGS = []
MAX_PAGES = 50
EXPORT_THRESHOLD = 50
COOLDOWN_SECONDS = 20
LORA_MAX_CONCURRENCY = 3
LORA_REQUEST_DELAY = 0.35

# Пользователи, которые могут добавлять LoRA.
# На сайте их username также отображается отдельным тегом, поэтому
# мы используем его для определения поля "Кто добавил".
LORA_ADDER_USERS = {
    "MarsTheFox", "FantDragon", "DumbFox", "Nighmare", "Loonie", "Diego",
    "LareysCors", "MrFox1828s", "LoonyTheRabbit", "Fenritty", "Fanfurryk",
    "Hanamory", "Tender", "PurpleCrystalFox", "Cristofer", "Massolar",
    "hag2hag", "Adrian", "Senpai_old", "TwoyPisos", "Vyke", "Xeus017",
    "KotoPero", "BoxyLeFoxy", "Elek", "yorn",
}
LORA_ADDER_USERS_LOWER = {name.lower(): name for name in LORA_ADDER_USERS}
FORWARDED_FILE = "forwarded.json"
USERS_FILE = "users.json"
LAST_REQUEST_TIME = 0
REQUEST_DELAY = 30.0


# ================= ПРЕМИУМ ЭМОДЗИ =================
def premium_emoji(emoji_id: str, fallback: str = "⭐") -> str:
    return f'<tg-emoji emoji-id="{emoji_id}">{fallback}</tg-emoji>'

PREMIUM_EMOJI = {
    "sparkle": premium_emoji("5325819430553263482", "🤩"),
    "fire": premium_emoji("5364703953407018920", "🔥"),
    "heart": premium_emoji("5364703953407018919", "❤️"),
    "star": premium_emoji("5364703953407018921", "⭐"),
    "cool": premium_emoji("5364703953407018922", "😎"),
    "party": premium_emoji("5364703953407018923", "🎉"),
}

EMOJI = {
    "brain": "🧠", "id": "🆔", "days": "🕸️", "delete": "🗑️", "search": "🔍",
    "stats": "📊", "settings": "⚙️", "tag": "🏷️", "clock": "⏰", "check": "✅",
    "warning": "⚠️", "error": "❌", "info": "ℹ️", "file": "📄", "stop": "🛑",
    "restart": "🔄", "lock": "🔒", "users": "👥", "log": "📜", "db": "🗄️"
}

def safe_html_text(text: str) -> str:
    return html.escape(text)

def markdown_to_html(text: str) -> str:
    if not text:
        return ""
    code_blocks = []
    inline_codes = []
    links = []
    tables = []

    def stash_table(m):
        # GFM-таблица -> аккуратная моноширинная (в legacy HTML таблиц нет)
        block = m.group(0)
        rows = []
        for line in block.strip().split("\n"):
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            rows.append(cells)
        # Вторая строка обязана быть разделителем: | --- | :---: | ---: |
        if len(rows) < 2 or not all(re.fullmatch(r":?-{2,}:?", c) for c in rows[1]):
            return block  # это не таблица — оставляем как есть
        header, body = rows[0], rows[2:]
        ncols = max(len(r) for r in [header] + body)
        all_rows = [r + [""] * (ncols - len(r)) for r in [header] + body]
        widths = [max(len(c) for c in col) for col in zip(*all_rows)]
        out = []
        for i, r in enumerate(all_rows):
            out.append(" | ".join(c.ljust(w) for c, w in zip(r, widths)))
            if i == 0:
                out.append("-+-".join("-" * w for w in widths))
        tables.append("<pre>" + html.escape("\n".join(out)) + "</pre>")
        return f"\x00TB{len(tables)-1}\x00"
    text = re.sub(r'(?:^[ \t]*\|[^\n]*\|[ \t]*$)(?:\n[ \t]*\|[^\n]*\|[ \t]*$)+', stash_table, text, flags=re.MULTILINE)

    def stash_code_block(m):
        lang = (m.group(1) or "").strip()
        code = html.escape(m.group(2))
        lang_attr = f' class="language-{html.escape(lang)}"' if lang else ""
        code_blocks.append(f"<pre><code{lang_attr}>{code}</code></pre>")
        return f"\x00CB{len(code_blocks)-1}\x00"
    text = re.sub(r'```(\w*)\n?(.*?)```', stash_code_block, text, flags=re.DOTALL)

    def stash_inline_code(m):
        inline_codes.append(f"<code>{html.escape(m.group(1))}</code>")
        return f"\x00IC{len(inline_codes)-1}\x00"
    text = re.sub(r'`([^`\n]+?)`', stash_inline_code, text)

    def stash_link(m):
        label, url = html.escape(m.group(1)), html.escape(m.group(2))
        links.append(f'<a href="{url}">{label}</a>')
        return f"\x00LK{len(links)-1}\x00"
    text = re.sub(r'\[([^\]]+)\]\((https?://[^\s\)]+)\)', stash_link, text)

    # Спойлеры ||текст|| (как в клиенте)
    text = re.sub(r'\|\|(.+?)\|\|', lambda m: f"\x01P\x01{m.group(1)}\x01p\x01", text, flags=re.DOTALL)

    # Блочные формулы $$...$$: legacy не умеет рендерить математику,
    # показываем исходник LaTeX моноширинно (в rich-режиме рендерятся нативно)
    text = re.sub(r'\$\$(.+?)\$\$', lambda m: f"\x01M\x01{m.group(1).strip()}\x01m\x01", text, flags=re.DOTALL)

    text = re.sub(r'^#{1,6}[ \t]+(.+?)[ \t]*$', lambda m: f"\x01B\x01{m.group(1)}\x01b\x01", text, flags=re.MULTILINE)

    def stash_blockquote(m):
        lines = [re.sub(r'^>[ \t]?', '', line) for line in m.group(0).split('\n')]
        inner = "\n".join(lines)
        # Длинные цитаты делаем сворачиваемыми
        if len(inner) > 180:
            return "\x01X\x01" + inner + "\x01q\x01"
        return "\x01Q\x01" + inner + "\x01q\x01"
    text = re.sub(r'^>.*(?:\n>.*)*', stash_blockquote, text, flags=re.MULTILINE)

    text = re.sub(r'^([ \t]*)[-*+][ \t]+', r'\1• ', text, flags=re.MULTILINE)
    text = re.sub(r'\*\*(.+?)\*\*', lambda m: f"\x01B\x01{m.group(1)}\x01b\x01", text, flags=re.DOTALL)
    text = re.sub(r'__(.+?)__', lambda m: f"\x01B\x01{m.group(1)}\x01b\x01", text, flags=re.DOTALL)
    text = re.sub(r'(?<!\*)\*([^\*\n]+?)\*(?!\*)', lambda m: f"\x01I\x01{m.group(1)}\x01i\x01", text)
    text = re.sub(r'(?<![\w_])_([^_\n]+?)_(?![\w_])', lambda m: f"\x01I\x01{m.group(1)}\x01i\x01", text)
    text = re.sub(r'~~(.+?)~~', lambda m: f"\x01S\x01{m.group(1)}\x01s\x01", text, flags=re.DOTALL)
    text = html.escape(text)
    text = (text
            .replace('\x01B\x01', '<b>').replace('\x01b\x01', '</b>')
            .replace('\x01I\x01', '<i>').replace('\x01i\x01', '</i>')
            .replace('\x01S\x01', '<s>').replace('\x01s\x01', '</s>')
            .replace('\x01P\x01', '<tg-spoiler>').replace('\x01p\x01', '</tg-spoiler>')
            .replace('\x01M\x01', '<code>').replace('\x01m\x01', '</code>')
            .replace('\x01Q\x01', '<blockquote>').replace('\x01X\x01', '<blockquote expandable>')
            .replace('\x01q\x01', '</blockquote>'))
    text = re.sub(r'\x00CB(\d+)\x00', lambda m: code_blocks[int(m.group(1))], text)
    text = re.sub(r'\x00IC(\d+)\x00', lambda m: inline_codes[int(m.group(1))], text)
    text = re.sub(r'\x00LK(\d+)\x00', lambda m: links[int(m.group(1))], text)
    text = re.sub(r'\x00TB(\d+)\x00', lambda m: tables[int(m.group(1))], text)
    return text


# ================= RICH MESSAGES (Telegram Bot API 10.1+) =================
# Нативное «богатое» форматирование ответов AI: настоящие таблицы, заголовки,
# вложенные списки, формулы ($..$ / $$..$$), сворачиваемые цитаты и код
# с подсветкой синтаксиса — как в новых сообщениях Telegram.
# Вызовы идут напрямую в Bot API, поэтому не зависят от версии aiogram.
# При любой ошибке бот автоматически откатывается на прежний HTML-вывод.

RICH_FORMAT_ENABLED = os.getenv("RICH_FORMAT", "1").strip().lower() in ("1", "true", "yes", "on")
RICH_MAX_LENGTH = 30000   # лимит Telegram — 32 768 символов на rich-сообщение, берём с запасом
RICH_FAIL_LIMIT = 5       # после стольких ошибок подряд rich отключается до рестарта
TG_API_BASE = "https://api.telegram.org/bot" + str(BOT_TOKEN)

RICH_FORMAT_HINT = (
    "Оформляй ответы в Markdown: заголовки (##, ###), списки, **жирный**, *курсив*, "
    "`инлайн-код`, блоки кода с указанием языка (например ```python), "
    "Markdown-таблицы (| колонка | колонка |), цитаты (>), спойлеры (||текст||). "
    "Математические формулы записывай в LaTeX: инлайновые в $...$, отдельные блоки в $$...$$."
)

_rich_fail_streak = 0


def _rich_ok() -> None:
    global _rich_fail_streak
    _rich_fail_streak = 0


def _rich_fail() -> None:
    global _rich_fail_streak, RICH_FORMAT_ENABLED
    _rich_fail_streak += 1
    if _rich_fail_streak >= RICH_FAIL_LIMIT and RICH_FORMAT_ENABLED:
        RICH_FORMAT_ENABLED = False
        logger.warning(f"⚠️ Rich-формат отключён до перезапуска: {RICH_FAIL_LIMIT} ошибок подряд")


async def _tg_api_call(method: str, payload: dict) -> dict:
    """Прямой вызов метода Bot API (возвращает разобранный JSON-ответ)."""
    def _post():
        return requests.post(f"{TG_API_BASE}/{method}", json=payload, timeout=30)
    try:
        resp = await asyncio.to_thread(_post)
        try:
            return resp.json()
        except ValueError:
            return {"ok": False, "description": f"HTTP {resp.status_code}"}
    except requests.RequestException as e:
        return {"ok": False, "description": str(e)[:200]}


def _markdown_segments(text: str) -> list[str]:
    """Делит markdown на верхнеуровневые блоки (абзацы, таблицы, код-блоки), не разрывая их."""
    segments, current = [], []
    in_code = False

    def flush():
        if current:
            segments.append("\n".join(current))
            current.clear()

    for line in text.split("\n"):
        stripped = line.lstrip()
        if stripped.startswith("```"):
            if in_code:
                current.append(line)
                flush()
                in_code = False
            else:
                flush()
                current.append(line)
                in_code = True
            continue
        if in_code:
            current.append(line)
            continue
        if current and current[-1].lstrip().startswith("|") and not stripped.startswith("|"):
            flush()  # таблица закончилась — дальше новый блок
        if stripped.startswith("|"):
            current.append(line)
            continue
        if not stripped:
            flush()
            continue
        current.append(line)
    flush()
    return segments


def split_markdown_for_rich(text: str, limit: int = RICH_MAX_LENGTH) -> list[str]:
    """Режет длинный markdown на части по границам блоков (лимит rich-сообщения)."""
    if len(text) <= limit:
        return [text]
    parts, buf = [], ""
    for seg in _markdown_segments(text):
        candidate = (buf + "\n\n" + seg) if buf else seg
        if len(candidate) <= limit:
            buf = candidate
            continue
        if buf:
            parts.append(buf)
            buf = ""
        while len(seg) > limit:
            cut = seg.rfind("\n", 0, limit)
            if cut <= 0:
                cut = limit
            parts.append(seg[:cut])
            seg = seg[cut:].lstrip("\n")
        buf = seg
    if buf:
        parts.append(buf)
    return parts or [text[:limit]]


async def _send_rich_parts(m, answer_md: str) -> None:
    """Отправляет очень длинный markdown серией rich-сообщений.
    Если какая-то часть не ушла — она отправляется классическим HTML."""
    parts = split_markdown_for_rich(answer_md)
    for i, part in enumerate(parts):
        resp = await _tg_api_call("sendRichMessage", {
            "chat_id": m.chat.id,
            "rich_message": {"markdown": part},
        })
        if resp.get("ok"):
            _rich_ok()
            if i < len(parts) - 1:
                await asyncio.sleep(0.3)
        else:
            _rich_fail()
            logger.warning(f"⚠️ sendRichMessage ошибка (часть {i + 1}): {resp.get('description', 'неизвестно')}")
            await send_long_message(m, markdown_to_html(part), parse_mode="HTML")


async def _send_legacy_ai_answer(m, status_msg, answer_md: str) -> None:
    """Прежний вариант вывода: HTML через aiogram (как было до rich-режима)."""
    answer_html = markdown_to_html(answer_md)
    if len(answer_html) <= MAX_MESSAGE_LENGTH:
        try:
            await status_msg.edit_text(answer_html, parse_mode="HTML")
            return
        except Exception as e:
            logger.warning(f"⚠️ Не удалось отредактировать сообщение: {e}")
    try:
        await status_msg.delete()
    except Exception:
        pass
    await send_long_message(m, answer_html, parse_mode="HTML")


async def send_ai_answer(m, status_msg, answer_md: str) -> None:
    """Красивый вывод ответа AI.

    1) Пробуем превратить статус «думаю…» в rich-сообщение прямо на месте
       (editMessageText + rich_message) — таблицы, формулы, заголовки.
    2) Если не вышло — удаляем статус и шлём новым rich-сообщением
       (длинные ответы автоматически делятся на части).
    3) Если rich недоступен — откат на прежний HTML-вывод.
    """
    if not RICH_FORMAT_ENABLED:
        await _send_legacy_ai_answer(m, status_msg, answer_md)
        return

    # 1) Редактируем статус на месте
    if len(answer_md) <= RICH_MAX_LENGTH:
        resp = await _tg_api_call("editMessageText", {
            "chat_id": status_msg.chat.id,
            "message_id": status_msg.message_id,
            "rich_message": {"markdown": answer_md},
        })
        if resp.get("ok"):
            _rich_ok()
            logger.info("✨ Ответ оформлен как rich-сообщение (edit)")
            return
        logger.info(f"ℹ️ Rich-edit не сработал ({resp.get('description', '?')}) — отправляю новым сообщением")

    # 2) Новое rich-сообщение
    try:
        await status_msg.delete()
    except Exception:
        pass
    if len(answer_md) <= RICH_MAX_LENGTH:
        resp = await _tg_api_call("sendRichMessage", {
            "chat_id": m.chat.id,
            "rich_message": {"markdown": answer_md},
        })
        if resp.get("ok"):
            _rich_ok()
            logger.info("✨ Ответ оформлен как rich-сообщение")
            return
        _rich_fail()
        logger.warning(f"⚠️ sendRichMessage ошибка: {resp.get('description', '?')}")
    else:
        await _send_rich_parts(m, answer_md)
        return

    # 3) Полный откат на классический HTML
    await _send_legacy_ai_answer(m, status_msg, answer_md)


# === ГЛОБАЛЬНЫЕ ПЕРЕМЕННЫЕ ===
bot_running = True
user_settings = {}
awaiting_conversion = set()
forwarded_messages = {}
known_users = {}
allowed_ai_users = set()
if OWNER_ID:
    allowed_ai_users.add(int(OWNER_ID))
allowed_ai_users |= EXTRA_ALLOWED_AI_USERS
ai_conversations = {}      # user_id -> list of {"role": "user"|"assistant", "text": str}
MAX_AI_HISTORY = 20        # храним последние 20 сообщений (10 пар)
# Vision fallback: порядок моделей, на которые бот переключается, если текущая не принимает изображения.
VISION_FALLBACK_MODELS = (
    "gemini-2.5-flash",
    "gemini-2.5-pro",
    "gpt-4o",
    "gpt-4.1",
    "llama-4-scout",
    "claude-sonnet-4-5",
)
VISION_ERROR_MARKERS = (
    "vision", "image", "multimodal", "unsupported", "not support",
    "does not support", "invalid content", "input type", "content type",
    "image_url", "image input", "visual",
)

allowed_ai_users_env = os.getenv("ALLOWED_AI_USERS", "")
if allowed_ai_users_env:
    for uid_str in allowed_ai_users_env.split(","):
        uid_str = uid_str.strip()
        if uid_str:
            try:
                allowed_ai_users.add(int(uid_str))
            except ValueError:
                pass
freellmapi_session = None
current_ai_model = DEFAULT_AI_MODEL
ai_memory = {}
MEMORY_FILE = "ai_memory.json"
log_handler = None
last_search_results = None
last_search_meta = None

# Настройка логирования
log_level = getattr(logging, LOG_LEVEL.upper(), logging.INFO)

class MoscowFormatter(logging.Formatter):
    def formatTime(self, record, datefmt=None):
        ct = datetime.fromtimestamp(record.created, tz=timezone(timedelta(hours=3)))
        return ct.strftime(datefmt or "%Y-%m-%d %H:%M:%S")

logging.basicConfig(level=log_level, format="%(asctime)s МСК | %(levelname)s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
logger = logging.getLogger(__name__)

if not BOT_TOKEN or not OWNER_ID:
    print("❌❌❌ КРИТИЧЕСКАЯ ОШИБКА ❌❌❌")
    print(f"BOT_TOKEN: {BOT_TOKEN}")
    print(f"OWNER_ID: {OWNER_ID}")
    print("Переменные окружения не загружены. Проверь .env файл.")
    for k in sorted(os.environ.keys()):
        print(f"  - {k}")
    sys.exit(1)

OWNER_ID_INT = int(OWNER_ID)
bot = Bot(token=BOT_TOKEN)

from aiogram.fsm.storage.memory import MemoryStorage
dp = Dispatcher(storage=MemoryStorage())

# === NEXUS MODSs ===
NEXUS_CMD_RE = re.compile(r"^/nexus\w*(@\w+)?(\s|$)", re.IGNORECASE)

def not_nexus(m: Message) -> bool:
    """True, если сообщение НЕ nexus-команда — для catch-all хендлеров."""
    return not (m.text and NEXUS_CMD_RE.match(m.text))

dp.include_router(nexus_router)
init_nexus(bot, OWNER_ID_INT)
dp.include_router(sticker_router)

# ================= TELEGRAM LOG HANDLER =================
class TelegramLogHandler(logging.Handler):
    def __init__(self, bot_token, chat_id, min_level=logging.INFO):
        super().__init__(level=min_level)
        self.bot_token = bot_token
        self.chat_id = chat_id
        self.last_send = 0
        self.cooldown = 3
        self.min_level = min_level
        self._lock = threading.Lock()

    def set_level(self, level):
        self.setLevel(level)
        self.min_level = level
        logger.info(f"📊 Уровень логов изменён на: {logging.getLevelName(level)}")

    def _send(self, msg):
        try:
            url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"
            data = {"chat_id": self.chat_id, "text": msg, "parse_mode": "HTML"}
            requests.post(url, json=data, timeout=10)
        except Exception as e:
            print(f"Failed to send log to Telegram: {e}")

    def emit(self, record):
        try:
            with self._lock:
                now = time.time()
                if now - self.last_send < self.cooldown:
                    return
                self.last_send = now
            moscow_time = datetime.now(timezone(timedelta(hours=3))).strftime('%H:%M:%S')
            level_emoji = {"DEBUG": "🔍", "INFO": "ℹ️", "WARNING": "⚠️", "ERROR": "❌", "CRITICAL": "🚨"}.get(record.levelname, "📋")
            msg = f"{level_emoji} <b>{record.levelname}:</b>\n\n🕐 МСК {moscow_time}\n📋 <code>{record.getMessage()}</code>"
            thread = threading.Thread(target=self._send, args=(msg,))
            thread.daemon = True
            thread.start()
        except Exception as e:
            print(f"Failed to send log to Telegram: {e}")

# ================= FREELLM API HTTP CLIENT =================
def init_freellmapi_http():
    global freellmapi_session
    if not FREELLMAPI_API_KEY:
        logger.warning("⚠️ FREELLMAPI_API_KEY не задан — AI-функции недоступны")
        return False
    try:
        freellmapi_session = requests.Session()
        freellmapi_session.headers.update({
            "Content-Type": "application/json",
            "Authorization": f"Bearer {FREELLMAPI_API_KEY}",
        })
        logger.info(f"✅ FreeLLM API HTTP client инициализирован ({FREELLMAPI_BASE_URL})")
        return True
    except Exception as e:
        logger.error(f"❌ Ошибка инициализации FreeLLM API HTTP: {e}")
        return False

# ================= ИНИЦИАЛИЗАЦИЯ ЛОГ-БОТА =================
async def init_log_bot():
    global log_handler
    if LOG_BOT_TOKEN and LOG_CHAT_ID:
        try:
            log_handler = TelegramLogHandler(LOG_BOT_TOKEN, LOG_CHAT_ID, min_level=log_level)
            log_handler.setFormatter(MoscowFormatter("%(message)s"))
            logger.addHandler(log_handler)
            logger.info("✅ Лог-бот подключён (уровень: " + LOG_LEVEL + ")")
            moscow_time = datetime.now(timezone(timedelta(hours=3))).strftime('%Y-%m-%d %H:%M:%S')
            url = f"https://api.telegram.org/bot{LOG_BOT_TOKEN}/sendMessage"
            data = {
                "chat_id": LOG_CHAT_ID,
                "text": "🟢 <b>Бот запущен (polling)!</b>\n\n🕐 МСК " + moscow_time + "\n📊 Лог-уровень: " + LOG_LEVEL,
                "parse_mode": "HTML"
            }
            await asyncio.to_thread(requests.post, url, json=data, timeout=10)
        except Exception as e:
            logger.warning("⚠️ Лог-бот не подключён: " + str(e))
    else:
        logger.warning("⚠️ LOG_BOT_TOKEN или LOG_CHAT_ID не заданы")

# ================= ХРАНИЛИЩЕ (JSON-файлы) =================
def load_forwarded():
    global forwarded_messages
    try:
        if os.path.exists(FORWARDED_FILE):
            with open(FORWARDED_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            forwarded_messages = {int(k): v for k, v in data.items()}
            logger.info(f"📦 Загружено {len(forwarded_messages)} пересланных сообщений")
    except Exception as e:
        logger.error("❌ Ошибка загрузки forwarded.json: " + str(e))
        forwarded_messages = {}

def save_forwarded():
    try:
        data = {str(k): v for k, v in forwarded_messages.items()}
        with open(FORWARDED_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
    except Exception as e:
        logger.error("❌ Ошибка сохранения forwarded.json: " + str(e))

def load_users():
    global known_users
    try:
        if os.path.exists(USERS_FILE):
            with open(USERS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            known_users = {int(k): v for k, v in data.items()}
            logger.info(f"👥 Загружено {len(known_users)} пользователей")
    except Exception as e:
        logger.error("❌ Ошибка загрузки users.json: " + str(e))
        known_users = {}

def save_users():
    try:
        data = {str(k): v for k, v in known_users.items()}
        with open(USERS_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.error("❌ Ошибка сохранения users.json: " + str(e))

SETTINGS_FILE = "settings.json"

def load_settings():
    global user_settings
    try:
        if os.path.exists(SETTINGS_FILE):
            with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            if data:
                user_settings[OWNER_ID_INT] = data
                logger.info("⚙️ Загружены настройки из файла")
                return
    except Exception as e:
        logger.warning("⚠️ Ошибка загрузки настроек: " + str(e))
    logger.info("⚙️ Используем настройки по умолчанию")

def save_settings(user_id):
    if user_id == OWNER_ID_INT:
        try:
            settings = user_settings.get(user_id, {})
            with open(SETTINGS_FILE, "w", encoding="utf-8") as f:
                json.dump(settings, f, indent=2, ensure_ascii=False)
        except Exception as e:
            logger.warning("⚠️ Ошибка сохранения настроек: " + str(e))

def load_memory():
    global ai_memory
    try:
        if os.path.exists(MEMORY_FILE):
            with open(MEMORY_FILE, "r", encoding="utf-8") as f:
                ai_memory = json.load(f)
            logger.info(f"🧠 Загружена память AI для {len(ai_memory)} моделей")
    except Exception as e:
        logger.error("❌ Ошибка загрузки ai_memory.json: " + str(e))
        ai_memory = {}

def save_memory():
    try:
        with open(MEMORY_FILE, "w", encoding="utf-8") as f:
            json.dump(ai_memory, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.error("❌ Ошибка сохранения ai_memory.json: " + str(e))

# ================= НАСТРОЙКИ ПОЛЬЗОВАТЕЛЯ =================
def get_settings(user_id):
    if user_id not in user_settings:
        user_settings[user_id] = {
            "min_days": DEFAULT_MIN_DAYS, "tags": DEFAULT_TAGS.copy(),
            "schedule": [], "last_check": 0, "is_checking": False
        }
    settings = user_settings[user_id]
    # Нормализуем также старые теги, загруженные из settings.json.
    if isinstance(settings.get("tags"), list):
        normalized_tags = []
        seen = set()
        for tag in settings["tags"]:
            tag = str(tag).strip().lower()
            if tag and tag not in seen:
                normalized_tags.append(tag)
                seen.add(tag)
        settings["tags"] = normalized_tags
    else:
        settings["tags"] = []
    return settings

def update_settings(user_id, **kwargs):
    settings = get_settings(user_id)
    if "tags" in kwargs:
        # Нормализуем теги в одном месте: любой регистр на входе,
        # внутри бота и в settings.json всегда только lowercase.
        raw_tags = kwargs["tags"] or []
        normalized_tags = []
        seen = set()
        for tag in raw_tags:
            tag = str(tag).strip().lower()
            if tag and tag not in seen:
                normalized_tags.append(tag)
                seen.add(tag)
        kwargs["tags"] = normalized_tags
    settings.update(kwargs)
    user_settings[user_id] = settings
    if user_id == OWNER_ID_INT:
        save_settings(user_id)

def check_cooldown(user_id):
    settings = get_settings(user_id)
    elapsed = time.time() - settings.get("last_check", 0)
    if elapsed >= COOLDOWN_SECONDS:
        return True, 0
    return False, int(COOLDOWN_SECONDS - elapsed)

# ================= ЗАПРОСЫ И ПАРСИНГ =================
_http_session = requests.Session()
_http_session.headers.update({"User-Agent": "Mozilla/5.0 (compatible; LoonieBot/1.0)", "Accept": "text/html,application/xhtml+xml", "Accept-Language": "ru,en;q=0.8"})
_http_session.mount("http://", requests.adapters.HTTPAdapter(pool_connections=10, pool_maxsize=10, max_retries=0))
_http_session.mount("https://", requests.adapters.HTTPAdapter(pool_connections=10, pool_maxsize=10, max_retries=0))

class SiteUnavailableError(RuntimeError):
    pass


async def ensure_site_available() -> None:
    """
    Быстро проверяет, доступен ли Lynther.
    Если сайт лежит/не отвечает/возвращает ошибку — поднимаем SiteUnavailableError.
    """
    test_url = BASE_URL

    try:
        response = await asyncio.to_thread(
            _http_session.get,
            test_url,
            timeout=(5, 15),
            allow_redirects=True,
        )
        response.raise_for_status()

        # Если сайт вернул 200, но пустую/подозрительно короткую страницу.
        if not response.text or len(response.text.strip()) < 50:
            raise SiteUnavailableError("сайт вернул пустую страницу")

    except requests.HTTPError as e:
        status = e.response.status_code if e.response is not None else "?"
        raise SiteUnavailableError(f"HTTP {status}") from e

    except requests.RequestException as e:
        raise SiteUnavailableError(str(e)) from e

_lora_request_sem = asyncio.Semaphore(LORA_MAX_CONCURRENCY)

async def fetch_with_retry(url, max_retries=5):
    # Ошибка 111 (Connection refused) означает, что удалённый сервер
    # временно не принимает новые TCP-соединения. Это не исправляется
    # повтором "в ту же секунду", поэтому используем экспоненциальную
    # паузу и уменьшаем параллельность запросов к Lynther.
    for attempt in range(1, max_retries + 1):
        try:
            async with _lora_request_sem:
                if LORA_REQUEST_DELAY:
                    await asyncio.sleep(LORA_REQUEST_DELAY)
                response = await asyncio.to_thread(
                    _http_session.get,
                    url,
                    timeout=(8, 25),
                )
            response.raise_for_status()
            return response.text
        except requests.RequestException as e:
            if attempt >= max_retries:
                logger.error(f"Не удалось получить {url} после {max_retries} попыток: {e}")
                return None

            # 1.5, 3, 6, 10 сек + небольшой jitter — сервер получает
            # время восстановить доступ, а несколько задач не синхронизируются.
            delay = min(1.5 * (2 ** (attempt - 1)), 10.0) + random.uniform(0, 0.5)
            logger.warning(
                f"Попытка {attempt}/{max_retries} не удалась для {url}: {e}. "
                f"Повтор через {delay:.1f} сек."
            )
            await asyncio.sleep(delay)
    return None


def _parse_lora_card(card, min_days):
    """Парсит карточку LoRA из нового дизайна (div.lora-card)."""
    
    # Проверяем, не заблокирована ли LoRA (badge "🔒 locked")
    badge = card.select_one(".lora-card__badge")
    if badge and "locked" in badge.get_text().lower():
        return None
    
    # ID LoRA из data-id атрибута
    lora_id = card.get("data-id", "")
    if not lora_id or lora_id == "0":
        return None
    
    # Название LoRA из title атрибута или текста
    title_elem = card.select_one(".lora-card__title")
    lora_name = title_elem.get("title", "") if title_elem else ""
    if not lora_name:
        lora_name = title_elem.get_text(strip=True) if title_elem else "Unknown"
    
    # Количество дней без использования
    stale_elem = card.select_one(".lora-card__stale")
    lora_days = 0
    if stale_elem:
        stale_text = stale_elem.get_text()
        days_match = re.search(r"(\d+)", stale_text)
        if days_match:
            lora_days = int(days_match.group(1))
    
    if lora_days < min_days:
        return None
    
    # Base model (первый тег с tag_black — это base model)
    base_model_elem = card.select_one("a.tag span.tag_black")
    base_model = base_model_elem.get_text(strip=True) if base_model_elem else None
    
    # Words/триггеры
    words_elem = card.select_one(".lora-card__words")
    words = words_elem.get_text(strip=True) if words_elem else ""
    
    # Requests count (uses)
    uses_elem = card.select_one(".lora-card__uses")
    requests_count = None
    if uses_elem:
        uses_text = uses_elem.get_text()
        req_match = re.search(r"([\d\s,]+)", uses_text)
        if req_match:
            requests_count = int(re.sub(r"\D", "", req_match.group(1)) or "0")
    
    # Все теги
    tag_elements = card.select("a.tag span")
    raw_tags = [tag.get_text(strip=True) for tag in tag_elements if tag.get_text(strip=True)]
    
    # Кто добавил (проверяем по списку разрешённых пользователей)
    added_by = next(
        (
            LORA_ADDER_USERS_LOWER[tag.lower()]
            for tag in raw_tags
            if tag.lower() in LORA_ADDER_USERS_LOWER
        ),
        None,
    )
    
    return {
        "id": lora_id,
        "days": lora_days,
        "name": lora_name,
        "url": SITE_BASE + "/?p=lora_d&lora_id=" + lora_id,
        "base_model": base_model,
        "words": words,
        "tags": raw_tags,
        "added_by": added_by,
        "requests": requests_count,
        "source_url": None  # В новом дизайне нет прямой ссылки на source в карточке
    }


def parse_loras_from_html(html_text, min_days):
    if not html_text: 
        return []
    try:
        soup = BeautifulSoup(html_text, "html.parser")
        # Новый дизайн: карточки в div с классом "lora-card"
        return [
            item 
            for card in soup.select("div.lora-card") 
            for item in [_parse_lora_card(card, min_days)] 
            if item
        ]
    except Exception as e:
        logger.error("Ошибка парсинга страницы: " + str(e))
        return []

def _page_url(page, tag=None):
    url = BASE_URL + (("&t=" + quote_plus(tag)) if tag else "")
    return url + (("&c=" + str(page)) if page > 1 else "")


async def _fetch_lora_page(page, min_days, tag=None):
    html_text = await fetch_with_retry(_page_url(page, tag))
    if not html_text:
        return page, [], False, False  # failed, do not treat as end of pagination
    
    soup = BeautifulSoup(html_text, "html.parser")
    # Проверяем наличие карточек LoRA
    has_cards = bool(soup.select("div.lora-card"))
    
    return page, parse_loras_from_html(html_text, min_days), has_cards, True

async def _find_loras(max_pages, min_days, tag=None):
    all_results, seen_ids, pages_scanned = [], set(), 0
    successful_pages = 0
    failed_pages = 0

    for batch_start in range(1, max_pages + 1, LORA_MAX_CONCURRENCY):
        if not bot_running:
            break

        pages = range(
            batch_start,
            min(batch_start + LORA_MAX_CONCURRENCY, max_pages + 1)
        )

        batch = sorted(
            await asyncio.gather(*(
                _fetch_lora_page(p, min_days, tag) for p in pages
            )),
            key=lambda x: x[0],
        )

        batch_success = 0
        stop = False

        for page, loras, has_cards, success in batch:
            pages_scanned += 1

            if not success:
                failed_pages += 1
                continue

            successful_pages += 1
            batch_success += 1

            if not has_cards:
                stop = True
                continue

            for lora in loras:
                if lora["id"] not in seen_ids:
                    seen_ids.add(lora["id"])
                    all_results.append(lora)

        # Если整 batch не удалось загрузить — сайт скорее всего недоступен.
        if batch_success == 0:
            raise SiteUnavailableError(
                "не удалось загрузить страницы поиска"
            )

        if stop:
            break

    if not bot_running:
        return all_results, pages_scanned

    if pages_scanned > 0 and successful_pages == 0:
        raise SiteUnavailableError(
            "не удалось загрузить ни одной страницы поиска"
        )

    if failed_pages:
        logger.warning(
            f"⚠️ Поиск завершился с частичными ошибками: "
            f"успешно {successful_pages}, ошибок {failed_pages}"
        )

    logger.info(
        f"=== {'Тег: ' + tag if tag else 'Все лоры'} готов === "
        f"Лор: {len(all_results)} | Стр: {pages_scanned}"
    )

    return all_results, pages_scanned


async def find_loras_by_tag(tag, min_days):
    return await _find_loras(MAX_PAGES, min_days, tag)


async def find_all_loras(min_days):
    return await _find_loras(MAX_PAGES, min_days)

# ================= ФОРМАТИРОВАНИЕ И ОТПРАВКА =================
def format_message(lora):
    lines = [EMOJI["brain"] + f'<a href="{lora["url"]}">{safe_html_text(lora["name"])}</a>',
             EMOJI["id"] + f' <code>ID: {lora["id"]}</code>',
             EMOJI["days"] + f' <b>{lora["days"]} дней</b> без использования']
    if lora.get("base_model"): lines.append("🧩 <b>Base:</b> " + safe_html_text(lora["base_model"]))
    if lora.get("words"): lines.append("🔤 <b>Words:</b> " + safe_html_text(lora["words"][:300]))
    if lora.get("requests") is not None: lines.append("📈 <b>Requests:</b> " + f'{lora["requests"]:,}'.replace(",", " "))
    lines += [EMOJI["delete"] + f' <code>/dellora {lora["id"]}</code>', "─" * 30]
    return "\n".join(lines)


MAX_MESSAGE_LENGTH = 4000

def split_long_message(text: str, max_length: int = MAX_MESSAGE_LENGTH) -> list[str]:
    if len(text) <= max_length:
        return [text]
    parts = []
    current = ""
    lines = text.split('\n')
    for line in lines:
        if len(line) > max_length:
            if current:
                parts.append(current)
                current = ""
            words = line.split(' ')
            temp = ""
            for word in words:
                if len(temp + ' ' + word) <= max_length:
                    temp += (' ' if temp else '') + word
                else:
                    if temp:
                        parts.append(temp)
                    temp = word
            if temp:
                current = temp
        elif len(current) + len(line) + 1 <= max_length:
            current += ('\n' if current else '') + line
        else:
            if current:
                parts.append(current)
            current = line
    if current:
        parts.append(current)
    return parts

async def send_long_message(message: Message, text: str, parse_mode: str = "HTML", split_code: bool = True):
    if len(text) <= MAX_MESSAGE_LENGTH:
        await message.answer(text, parse_mode=parse_mode)
        return
    parts = split_long_message(text, MAX_MESSAGE_LENGTH)
    for i, part in enumerate(parts, 1):
        if len(parts) > 1:
            prefix = f"<i>({i}/{len(parts)})</i>\n" if parse_mode == "HTML" else f"({i}/{len(parts)})\n"
            part = prefix + part
        try:
            await message.answer(part, parse_mode=parse_mode)
            if i < len(parts):
                await asyncio.sleep(0.3)
        except Exception as e:
            logger.error(f"❌ Ошибка отправки части {i}: {e}")
            if parse_mode:
                await message.answer(part, parse_mode=None)

def make_export_file(loras, language="ru"):
    if language == "en":
        lines = ["# Super gay sexxx", f"# LoRAs: {len(loras)}", ""]
        labels = {"base": "Base Model", "unused": "Unused for", "url": "LoRA URL", "delete": "Delete command"}
    else:
        lines = ["# Super gay sexxx", f"# Лор: {len(loras)}", ""]
        labels = {"base": "Base Model", "unused": "Не использовалась", "url": "Lora URL", "delete": "Команда удаления"}

    for l in loras:
        lines += [
            f"[LORA #{l['id']}] {l['name']}",
            f"ID: {l['id']}",
            f"{labels['base']}: {l.get('base_model') or '-'}",
            f"{labels['unused']}: {l.get('days', '-')} days" if language == "en" else f"{labels['unused']}: {l.get('days', '-')} дней",
            f"{labels['url']}: {l['url']}",
            f"{labels['delete']}: /dellora {l['id']}",
            "",
        ]
    return "\n".join(lines).encode("utf-8")


async def send_loras_to_chat(message, loras, total_pages):
    await message.answer(EMOJI["stats"] + " Найдено: <b>" + str(len(loras)) + "</b> лор", parse_mode="HTML")
    for i, lora in enumerate(loras, 1):
        await message.answer(format_message(lora), parse_mode="HTML")
        await asyncio.sleep(0.3 if i%10 else 0.5)
    if loras:
        avg = sum(l["days"] for l in loras) // len(loras)
        mx, mn = max(loras, key=lambda x:x["days"]), min(loras, key=lambda x:x["days"])
        await message.answer(f"\n{EMOJI['stats']} Страниц: {total_pages} | Лор: {len(loras)} | Среднее: {avg}д | Макс: {mx['days']}д", parse_mode="HTML")

async def send_loras_as_file(message, loras, total_pages, min_days, tags):
    content = make_export_file(loras, language="ru")
    file = BufferedInputFile(file=content, filename="loonie_export_" + datetime.now(timezone(timedelta(hours=3))).strftime("%Y%m%d_%H%M") + ".txt")
    caption = EMOJI["file"] + " <b>Экспорт лор</b>\nЛор: " + str(len(loras)) + "\nПорог: >= " + str(min_days) + " дней"
    if tags: caption += "\nТеги: " + ", ".join(tags)
    await message.answer_document(document=file, caption=caption, parse_mode="HTML")
    if loras:
        avg = sum(l["days"] for l in loras) // len(loras)
        mx = max(loras, key=lambda x:x["days"])
        await message.answer(f"{EMOJI['stats']} Страниц: {total_pages} | Лор: {len(loras)} | Среднее: {avg}д | Макс: {mx['days']}д", parse_mode="HTML")

def convert_e621_tags(tag_string):
    tag_string = tag_string.strip().strip('[]')
    tags = tag_string.split()
    converted = [tag.replace('_', ' ').replace('(', '\\(').replace(')', '\\)') for tag in tags]
    return ', '.join(converted)

# ================= ОТСЛЕЖИВАНИЕ ПОЛЬЗОВАТЕЛЕЙ =================
def track_user(user_id, username=None, full_name=None):
    if not isinstance(user_id, int):
        if hasattr(user_id, 'from_user'):
            user_id = user_id.from_user.id
        elif isinstance(user_id, str):
            try:
                user_id = int(user_id)
            except (ValueError, TypeError):
                logger.error(f"❌ Неверный user_id: {user_id}")
                return
    now = time.time()
    if user_id not in known_users:
        known_users[user_id] = {
            "username": username,
            "full_name": full_name,
            "first_seen": now,
            "last_seen": now,
            "messages_count": 0,
            "forwarded": False,
            "blocked": False,
            "unsubscribed": False
        }
        logger.info(f"🆕 Новый пользователь: {full_name} (@{username}) [{user_id}]")
    else:
        known_users[user_id]["last_seen"] = now
        known_users[user_id]["messages_count"] += 1
        if username:
            known_users[user_id]["username"] = username
        if full_name:
            known_users[user_id]["full_name"] = full_name
    save_users()

def mark_user_forwarded(user_id):
    if not isinstance(user_id, int):
        if hasattr(user_id, 'from_user'):
            user_id = user_id.from_user.id
        elif isinstance(user_id, str):
            try:
                user_id = int(user_id)
            except:
                return
    if user_id in known_users:
        known_users[user_id]["forwarded"] = True
        save_users()

# ================= FREELLM API HTTP CLIENT (расширенный) =================

async def ask_ai_http(prompt: str, history: list = None, model_key: str = None, image_data: str = None, image_mime: str = "image/jpeg", allow_vision_fallback: bool = True) -> dict:
    """Запрос к FreeLLM. Поддерживает обычный текст и OpenAI-compatible vision.

    image_data — data URL (data:image/...;base64,...). При ошибке vision автоматически
    пробует модели из VISION_FALLBACK_MODELS, не меняя выбранную пользователем модель.
    """
    model_key = model_key or current_ai_model

    if not freellmapi_session or not FREELLMAPI_API_KEY:
        return {"success": False, "error": "FreeLLM API не инициализирован"}

    def build_messages(selected_model_key: str):
        model_info = AVAILABLE_AI_MODELS.get(selected_model_key, AVAILABLE_AI_MODELS.get(DEFAULT_AI_MODEL, {}))
        messages = []
        memory_text = ai_memory.get(selected_model_key, "")
        if memory_text:
            messages.append({"role": "system", "content": memory_text})
        if RICH_FORMAT_ENABLED:
            messages.append({"role": "system", "content": RICH_FORMAT_HINT})
        if history:
            for msg in history:
                role = "user" if msg.get("role") == "user" else "assistant"
                # Старый формат истории: {role, text}. Новый может содержать image_data/image_mime.
                msg_image = msg.get("image_data")
                msg_text = msg.get("text", "")
                if role == "user" and msg_image:
                    content = [
                        {"type": "text", "text": msg_text or "Опиши/проанализируй это изображение."},
                        {"type": "image_url", "image_url": {"url": msg_image}},
                    ]
                else:
                    content = msg_text
                messages.append({"role": role, "content": content})
        if image_data:
            user_content = [
                {"type": "text", "text": prompt or "Проанализируй это изображение."},
                {"type": "image_url", "image_url": {"url": image_data}},
            ]
        else:
            user_content = prompt
        messages.append({"role": "user", "content": user_content})
        return messages, model_info

    def looks_like_vision_error(status_code: int, body: str) -> bool:
        if status_code not in (400, 404, 415, 422):
            return False
        low = (body or "").lower()
        return any(marker in low for marker in VISION_ERROR_MARKERS)

    candidates = [model_key]
    if image_data and allow_vision_fallback:
        for candidate in VISION_FALLBACK_MODELS:
            if candidate not in candidates and candidate in AVAILABLE_AI_MODELS:
                candidates.append(candidate)

    last_error = "Не удалось получить ответ от AI"

    for candidate_index, selected_model_key in enumerate(candidates):
        model_info = AVAILABLE_AI_MODELS.get(selected_model_key, AVAILABLE_AI_MODELS.get(DEFAULT_AI_MODEL, {}))
        model_name = model_info.get("name", selected_model_key)
        messages, _ = build_messages(selected_model_key)
        payload = {
            "model": model_name,
            "messages": messages,
            "temperature": model_info.get("temp", 0.7),
            "max_tokens": model_info.get("max_tokens", 8192),
        }

        for attempt in range(AI_MAX_RETRIES):
            try:
                def make_request():
                    return freellmapi_session.post(
                        FREELLMAPI_CHAT_URL,
                        json=payload,
                        timeout=(15, 180)
                    )

                response = await asyncio.to_thread(make_request)
                body_text = response.text[:1000] if response is not None else ""

                if response.status_code == 200:
                    try:
                        data = response.json()
                    except ValueError:
                        last_error = "Некорректный ответ от AI"
                    else:
                        choices = data.get("choices", [])
                        if choices:
                            message = choices[0].get("message", {})
                            answer_content = message.get("content")
                            if isinstance(answer_content, list):
                                answer_text = "".join(
                                    part.get("text", "") if isinstance(part, dict) else str(part)
                                    for part in answer_content
                                ).strip()
                            else:
                                answer_text = (answer_content or "").strip()
                            if answer_text:
                                return {
                                    "success": True,
                                    "text": answer_text,
                                    "model_used": selected_model_key,
                                    "fallback": candidate_index > 0,
                                }
                            reasoning = message.get("reasoning")
                            if reasoning:
                                return {
                                    "success": True,
                                    "text": reasoning.strip(),
                                    "model_used": selected_model_key,
                                    "fallback": candidate_index > 0,
                                }
                        last_error = "Пустой ответ от AI"

                elif image_data and allow_vision_fallback and looks_like_vision_error(response.status_code, body_text):
                    last_error = f"Модель {selected_model_key} не поддерживает изображения"
                    logger.warning(f"🖼️ Vision не поддержан моделью {selected_model_key}: HTTP {response.status_code}; пробуем fallback")
                    break
                elif response.status_code in (401, 402, 400, 404):
                    if response.status_code == 401:
                        last_error = "Ошибка авторизации AI"
                    elif response.status_code == 402:
                        last_error = "Недостаточно кредитов AI"
                    elif response.status_code == 404:
                        last_error = "Выбранная AI-модель недоступна"
                    else:
                        last_error = "AI отклонил запрос"
                    return {"success": False, "error": last_error}
                elif response.status_code == 429:
                    last_error = "AI временно ограничил количество запросов"
                elif response.status_code >= 500:
                    last_error = "Сервер AI временно недоступен"
                else:
                    last_error = f"AI вернул HTTP {response.status_code}"

            except requests.exceptions.Timeout:
                last_error = "AI не ответил в течение 180 секунд"
            except requests.exceptions.ConnectionError:
                last_error = "Нет соединения с AI"
            except Exception as e:
                logger.error(f"❌ FreeLLM API HTTP error (попытка {attempt + 1}, модель {selected_model_key}): {e}")
                last_error = "Внутренняя ошибка AI"

            if attempt < AI_MAX_RETRIES - 1:
                logger.warning(
                    f"⚠️ AI-запрос не удался, модель={selected_model_key}, повтор {attempt + 2}/{AI_MAX_RETRIES} "
                    f"через {AI_RETRY_DELAYS[attempt]} сек."
                )
                await asyncio.sleep(AI_RETRY_DELAYS[attempt])

        # Следующий candidate запускается только для vision-запроса после явной ошибки поддержки.
        if not image_data or not allow_vision_fallback:
            break

    return {"success": False, "error": last_error}


async def telegram_photo_to_data_url(message: Message) -> tuple[str, str] | None:
    """Скачивает Telegram photo и возвращает (data_url, mime_type)."""
    if not message.photo:
        return None
    try:
        photo = message.photo[-1]
        file = await bot.get_file(photo.file_id)
        import io
        buffer = io.BytesIO()
        await bot.download_file(file.file_path, buffer)
        raw = buffer.getvalue()
        if not raw:
            return None
        mime = "image/jpeg"
        data_url = f"data:{mime};base64,{base64.b64encode(raw).decode('ascii')}"
        return data_url, mime
    except Exception as e:
        logger.error(f"❌ Не удалось скачать изображение из Telegram: {e}")
        return None


async def generate_speech(text: str, model: str = "tts-1", voice: str = "alloy") -> dict:
    """Генерация аудио через /v1/audio/speech"""
    if not freellmapi_session or not FREELLMAPI_API_KEY:
        return {"success": False, "error": "FreeLLM API не инициализирован"}
    payload = {
        "model": model,
        "input": text,
        "voice": voice,
    }
    try:
        def _post():
            return freellmapi_session.post(FREELLMAPI_AUDIO_SPEECH_URL, json=payload, timeout=60)
        r = await asyncio.to_thread(_post)
        if r.status_code == 200:
            return {"success": True, "audio_bytes": r.content}
        elif r.status_code == 429:
            return {"success": False, "error": "🔄 Лимит TTS. Подожди."}
        elif r.status_code >= 500:
            return {"success": False, "error": "⚠️ Серверная ошибка TTS."}
        else:
            return {"success": False, "error": f"⚠️ HTTP {r.status_code}: {r.text[:150]}"}
    except requests.exceptions.Timeout:
        return {"success": False, "error": "⏱️ Таймаут генерации аудио."}
    except Exception as e:
        logger.error(f"❌ TTS error: {e}")
        return {"success": False, "error": f"⚠️ Ошибка: {str(e)[:200]}"}


async def transcribe_audio(file_path: str, model: str = "whisper-1") -> dict:
    """Распознавание речи через /v1/audio/transcriptions"""
    if not freellmapi_session or not FREELLMAPI_API_KEY:
        return {"success": False, "error": "FreeLLM API не инициализирован"}
    try:
        def _post():
            with open(file_path, "rb") as f:
                files = {"file": f}
                data = {"model": model}
                return freellmapi_session.post(FREELLMAPI_AUDIO_TRANSCRIPT_URL, files=files, data=data, timeout=60)
        r = await asyncio.to_thread(_post)
        if r.status_code == 200:
            data = r.json()
            text = data.get("text", "").strip()
            if text:
                return {"success": True, "text": text}
            return {"success": False, "error": "Пустой результат транскрипции"}
        elif r.status_code == 429:
            return {"success": False, "error": "🔄 Лимит распознавания речи. Подожди."}
        elif r.status_code >= 500:
            return {"success": False, "error": "⚠️ Серверная ошибка распознавания."}
        else:
            return {"success": False, "error": f"⚠️ HTTP {r.status_code}: {r.text[:150]}"}
    except requests.exceptions.Timeout:
        return {"success": False, "error": "⏱️ Таймаут распознавания речи."}
    except Exception as e:
        logger.error(f"❌ Transcription error: {e}")
        return {"success": False, "error": f"⚠️ Ошибка: {str(e)[:200]}"}


# ================= СТАТУСЫ И АНИМАЦИЯ =================
THINKING_PHRASES = [
    "🧠 <i>Перебираю нейроны...</i>",
    "⚙️ <i>Крутю шестерёнки...</i>",
    "🔮 <i>Заглядываю в матрицу...</i>",
    "🐾 <i>Принюхиваюсь к данным...</i>",
    "🚀 <i>Разгоняю токены...</i>",
    "🍵 <i>Завариваю чайник с промптом...</i>",
    "🎨 <i>Подбираю слова...</i>",
    "🔋 <i>Заряжаю контекст...</i>",
    "🌌 <i>Исследую космос ответов...</i>",
    "🛠️ <i>Собираю ответ по кусочкам...</i>",
]

VISION_PHRASES = [
    "👁️ <i>Всматриваюсь в пиксели...</i>",
    "🖼️ <i>Анализирую цвета и формы...</i>",
    "🔍 <i>Изучаю детали...</i>",
    "👀 <i>Смотрю в оба...</i>",
    "🎨 <i>Оцениваю композицию...</i>",
    "🦊 <i>Нюхаю картинку...</i>",
]

VOICE_PHRASES = [
    "👂 <i>Прислушиваюсь...</i>",
    "🎙️ <i>Распознаю волны...</i>",
    "🦻 <i>Улавливаю смысл...</i>",
    "🎧 <i>Настраиваю частоты...</i>",
]

TTS_PHRASES = [
    "🗣️ <i>Прочищаю голосовые связки...</i>",
    "🎙️ <i>Настраиваю микрофон...</i>",
    "🎵 <i>Подбираю интонацию...</i>",
    "🎼 <i>Распеваюсь...</i>",
]

async def run_with_animation(message: Message, phrases: list, coro):
    """
    Запускает фоновую анимацию статуса (смена текста каждые 2.5 сек)
    и основную задачу. Когда основная задача завершится, анимация остановится.
    """
    stop_event = asyncio.Event()

    async def animator():
        idx = 0
        try:
            await message.edit_text(phrases[0], parse_mode="HTML")
        except Exception:
            pass
        
        while not stop_event.is_set():
            await asyncio.sleep(10)
            if stop_event.is_set():
                break
            idx += 1
            try:
                await message.edit_text(phrases[idx % len(phrases)], parse_mode="HTML")
            except Exception:
                pass

    task = asyncio.create_task(animator())
    try:
        result = await coro
        return result
    finally:
        stop_event.set()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

# ================= ОБРАТНАЯ СВЯЗЬ =================

# 1. Сначала ответы владельца на пересланные сообщения
@dp.message(F.from_user.id == OWNER_ID_INT, F.reply_to_message)
async def handle_owner_reply(message: Message):
    """Обрабатывает ТОЛЬКО ответы владельца на пересланные сообщения"""
    reply_msg_id = message.reply_to_message.message_id
    logger.info(f"📨 Владелец ответил на message_id={reply_msg_id}")
    if reply_msg_id in forwarded_messages:
        user_id = forwarded_messages[reply_msg_id]
        logger.info(f"✅ Найдено соответствие: message_id={reply_msg_id} → user_id={user_id}")
        try:
            if message.text:
                await bot.send_message(chat_id=user_id, text=f"{PREMIUM_EMOJI['sparkle']} {message.text}", parse_mode="HTML")
            if message.photo:
                await bot.send_photo(chat_id=user_id, photo=message.photo[-1].file_id, caption=message.caption or "")
            elif message.video:
                await bot.send_video(chat_id=user_id, video=message.video.file_id, caption=message.caption or "")
            elif message.voice:
                await bot.send_voice(chat_id=user_id, voice=message.voice.file_id)
            elif message.audio:
                await bot.send_audio(chat_id=user_id, audio=message.audio.file_id)
            elif message.document:
                await bot.send_document(chat_id=user_id, document=message.document.file_id)
            elif message.sticker:
                await bot.send_sticker(chat_id=user_id, sticker=message.sticker.file_id)
            await message.answer(f"{EMOJI['check']} Ответ отправлен пользователю {user_id}", parse_mode="HTML")
            del forwarded_messages[reply_msg_id]
            save_forwarded()
            return
        except Exception as e:
            logger.error("Ошибка отправки ответа: " + str(e))
            await message.answer(f"{EMOJI['error']} Не удалось отправить: {str(e)[:100]}", parse_mode="HTML")
            return
    else:
        logger.info(f"⚠️ message_id={reply_msg_id} не найден в forwarded_messages")


# 2. Затем диалог с AI (чтобы перехватывать сообщения до пересылки владельцу)
@dp.message(lambda m: m.from_user.id in ai_conversations and m.text and not m.text.startswith('/'))
async def handle_ai_conversation(m: Message):
    user_id = m.from_user.id
    prompt = m.text.strip()
    if not prompt:
        return
    
    ai_conversations[user_id].append({"role": "user", "text": prompt})
    if len(ai_conversations[user_id]) > MAX_AI_HISTORY:
        ai_conversations[user_id] = ai_conversations[user_id][-MAX_AI_HISTORY:]
        
    status_msg = await m.answer(f"{EMOJI['brain']} <i>Начинаю думать...</i>", parse_mode="HTML")
    history = ai_conversations[user_id][:-1]
    
    async def _do_ai():
        return await ask_ai_http(prompt, history=history)
        
    result = await run_with_animation(status_msg, THINKING_PHRASES, _do_ai())
    
    if result["success"]:
        answer_text = result["text"]
        ai_conversations[user_id].append({"role": "assistant", "text": answer_text})
        await send_ai_answer(m, status_msg, answer_text)
        logger.info(f"🤖 AI диалог [{user_id}]: '{prompt[:50]}...' → ответ ({len(answer_text)} символов)")
    else:
        await status_msg.edit_text(f"{EMOJI['error']} Не удалось получить ответ. Попробуй ещё раз позже.", parse_mode="HTML")
        logger.warning(f"⚠️ AI диалог [{user_id}] ошибка после {AI_MAX_RETRIES} попыток: {result['error']}")

@dp.message(lambda m: m.from_user.id in ai_conversations and m.photo)
async def handle_ai_photo(m: Message):
    user_id = m.from_user.id
    status_msg = await m.answer(f"{EMOJI['brain']} <i>Начинаю анализ...</i>", parse_mode="HTML")
    
    async def _do_vision_full():
        photo_result = await telegram_photo_to_data_url(m)
        if not photo_result:
            return {"success": False, "error": "Не удалось скачать изображение."}
        image_data, image_mime = photo_result
        prompt_text = (m.caption or " ").strip() or "Проанализируй это изображение и опиши, что на нём изображено."
        history = ai_conversations[user_id][:]
        return await ask_ai_http(
            prompt_text, history=history, image_data=image_data, 
            image_mime=image_mime, allow_vision_fallback=True,
        )

    try:
        result = await run_with_animation(status_msg, VISION_PHRASES, _do_vision_full())
        
        if result["success"]:
            answer_text = result["text"]
            ai_conversations[user_id].append({"role": "user", "text": (m.caption or "").strip(), "image_data": "img", "image_mime": "img"})
            ai_conversations[user_id].append({"role": "assistant", "text": answer_text})
            if len(ai_conversations[user_id]) > MAX_AI_HISTORY:
                ai_conversations[user_id] = ai_conversations[user_id][-MAX_AI_HISTORY:]
            if result.get("fallback"):
                used = result.get("model_used", "vision-модель")
                answer_text += f"\n\n*🖼️ Текущая модель не поддержала изображение. Использована: {used}*"
            await send_ai_answer(m, status_msg, answer_text)
        
            logger.info(f"🖼️ AI фото [{user_id}] → модель {result.get('model_used', current_ai_model)}")
        else:
            await status_msg.edit_text(f"{EMOJI['error']} Не удалось обработать изображение.\n\n<i>{safe_html_text(result['error'])}</i>", parse_mode="HTML")
            logger.warning(f"⚠️ AI фото [{user_id}] ошибка: {result['error']}")
    except Exception as e:
        logger.error(f"❌ Ошибка обработки изображения: {e}")
        try:
            await status_msg.edit_text(f"{EMOJI['error']} Ошибка обработки изображения: {safe_html_text(str(e)[:200])}", parse_mode="HTML")
        except Exception:
            pass


@dp.message(lambda m: m.from_user.id in ai_conversations and m.voice)
async def handle_ai_voice(m: Message):
    user_id = m.from_user.id
    voice = m.voice
    status_msg = await m.answer(f"{EMOJI['brain']} <i>Начинаю слушать...</i>", parse_mode="HTML")
    
    try:
        async def _do_transcribe():
            file = await bot.get_file(voice.file_id)
            file_path = f"/tmp/ai_voice_{user_id}_{voice.file_unique_id}.ogg"
            await bot.download_file(file.file_path, file_path)
            result = await transcribe_audio(file_path)
            try: os.remove(file_path)
            except: pass
            return result
            
        result = await run_with_animation(status_msg, VOICE_PHRASES, _do_transcribe())
        
        if not result["success"]:
            await status_msg.edit_text(f"{EMOJI['error']} {result['error']}", parse_mode="HTML")
            return
            
        transcribed_text = result["text"]
        await status_msg.edit_text(f"🎤 <i>{safe_html_text(transcribed_text[:200])}</i>", parse_mode="HTML")
        
        ai_conversations[user_id].append({"role": "user", "text": transcribed_text})
        if len(ai_conversations[user_id]) > MAX_AI_HISTORY:
            ai_conversations[user_id] = ai_conversations[user_id][-MAX_AI_HISTORY:]
            
        think_msg = await m.answer(f"{EMOJI['brain']} <i>Начинаю думать...</i>", parse_mode="HTML")
        history = ai_conversations[user_id][:-1]
        
        async def _do_ai_text():
            return await ask_ai_http(transcribed_text, history=history)
            
        ai_result = await run_with_animation(think_msg, THINKING_PHRASES, _do_ai_text())
        
        if ai_result["success"]:
            answer_text = ai_result["text"]
            ai_conversations[user_id].append({"role": "assistant", "text": answer_text})
            await send_ai_answer(m, think_msg, answer_text)
        
            logger.info(f"🤖 AI голос [{user_id}]: '{transcribed_text[:50]}...' → ответ ({len(answer_text)} символов)")
        else:
            await think_msg.edit_text(f"{EMOJI['error']} Не удалось получить ответ. Попробуй ещё раз позже.", parse_mode="HTML")
            logger.warning(f"⚠️ AI голос [{user_id}] ошибка после {AI_MAX_RETRIES} попыток: {ai_result['error']}")
    except Exception as e:
        logger.error(f"❌ Ошибка обработки голосового: {e}")
        await status_msg.edit_text(f"{EMOJI['error']} Ошибка обработки голоса: {str(e)[:100]}", parse_mode="HTML")
    

# 3. И только потом пересылка обычных сообщений не-владельцев
fallback_router = Router(name="fallback")

@fallback_router.message(F.from_user.id != OWNER_ID_INT)
async def handle_user_message(message: Message):
    user_id = message.from_user.id
    if user_id in known_users and known_users[user_id].get("blocked", False):
        logger.info(f"🚫 Игнорировано сообщение от заблокированного пользователя {user_id}")
        return
    if message.text and message.text.strip() == "/start":
        track_user(user_id, message.from_user.username, message.from_user.full_name)
        return
    username = message.from_user.username or None
    full_name = message.from_user.full_name
    track_user(user_id, username, full_name)
    try:
        forwarded = await message.forward(chat_id=OWNER_ID_INT)
        forwarded_messages[forwarded.message_id] = user_id
        save_forwarded()
        mark_user_forwarded(user_id)
        moscow_time = datetime.now(timezone(timedelta(hours=3))).strftime('%H:%M')
        user_info = f"<b>Сообщение от:</b>\n• Имя: {full_name}\n• Username: @{username or 'нет'}\n• ID: <code>{user_id}</code>\n• Время: 🕐 МСК {moscow_time}\n\n<i>Ответьте на пересланное сообщение чтобы ответить</i>"
        await bot.send_message(chat_id=OWNER_ID_INT, text=user_info, parse_mode="HTML")
    except Exception as e:
        logger.error("Ошибка пересылки: " + str(e))

# ================= КОМАНДЫ =================
@dp.message(Command("users"))
async def cmd_users(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        await cmd_start(m)
        return
    if not known_users:
        await m.answer(f"{EMOJI['info']} Пока никто не писал боту", parse_mode="HTML")
        return
    sorted_users = sorted(known_users.items(), key=lambda x: (not x[1].get("forwarded", False), -x[1].get("messages_count", 0)))
    txt = f"{EMOJI['users']} <b>Пользователи ({len(sorted_users)}):</b>\n\n"
    for user_id, data in sorted_users:
        name = data.get("full_name", "Unknown")
        username = data.get("username")
        first = datetime.fromtimestamp(data["first_seen"], tz=timezone(timedelta(hours=3))).strftime("%d.%m")
        last = datetime.fromtimestamp(data["last_seen"], tz=timezone(timedelta(hours=3))).strftime("%d.%m")
        msgs = data.get("messages_count", 1)
        fwd = "📬" if data.get("forwarded") else ""
        user_line = f"{fwd} <code>{user_id}</code> — {name}" + (f" (@{username})" if username else "") + f" | 💬 {msgs} | 📅 {first}–{last}\n"
        if len(txt) + len(user_line) > 4000:
            txt += "\n<i>...и ещё</i>"
            break
        txt += user_line
    await m.answer(txt, parse_mode="HTML")

@dp.message(Command("write", "sms"))
async def cmd_write(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        return
    parts = m.text.split(maxsplit=2)
    if len(parts) < 3:
        await m.answer(
            f"{EMOJI['warning']} <b>Использование:</b>\n"
            f"<code>/write &lt;user_id&gt; &lt;сообщение&gt;</code>\n\n"
            f"<b>Пример:</b>\n"
            f"<code>/write 123456789 Привет! Это тестовое сообщение.</code>\n\n"
            f"<i>Используй /users чтобы узнать ID пользователей</i>",
            parse_mode="HTML"
        )
        return
    try:
        target_user_id = int(parts[1])
        message_text = parts[2]
        if target_user_id not in known_users:
            await m.answer(
                f"{EMOJI['warning']} Пользователь <code>{target_user_id}</code> не найден в базе.\n"
                f"<i>Он никогда не писал боту или данные были сброшены</i>",
                parse_mode="HTML"
            )
            return
        user_info = known_users[target_user_id]
        username = user_info.get("username", "нет")
        name = user_info.get("full_name", "Unknown")
        await bot.send_message(chat_id=target_user_id, text=f"{PREMIUM_EMOJI['sparkle']} {message_text}", parse_mode="HTML")
        await m.answer(
            f"{EMOJI['check']} <b>Сообщение отправлено!</b>\n\n"
            f"👤 Пользователь: {name} (@{username})\n"
            f"🆔 ID: <code>{target_user_id}</code>\n"
            f"📝 Текст: <i>{message_text[:50]}{'...' if len(message_text) > 50 else ''}</i>",
            parse_mode="HTML"
        )
        logger.info(f"📤 Сообщение отправлено пользователю {target_user_id} ({name})")
    except ValueError:
        await m.answer(f"{EMOJI['error']} Неверный формат user_id. Используй числа.", parse_mode="HTML")
    except Exception as e:
        logger.error("Ошибка отправки сообщения: " + str(e))
        await m.answer(f"{EMOJI['error']} Ошибка: {str(e)[:100]}", parse_mode="HTML")

@dp.message(Command("broadcast"))
async def cmd_broadcast(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        return
    parts = m.text.split(maxsplit=1)
    if len(parts) < 2:
        await m.answer(
            f"{EMOJI['warning']} <b>Использование:</b>\n"
            f"<code>/broadcast &lt;текст сообщения&gt;</code>\n\n"
            f"<b>Пример:</b>\n"
            f"<code>/broadcast Всем привет! Обновление бота уже доступно!</code>\n\n"
            f"<i>Сообщение будет отправлено всем {len(known_users)} пользователям</i>",
            parse_mode="HTML"
        )
        return
    message_text = parts[1]
    total_users = len(known_users)
    if total_users == 0:
        await m.answer(f"{EMOJI['info']} Пока нет пользователей для рассылки.", parse_mode="HTML")
        return
    await m.answer(
        f"{EMOJI['info']} <b>Рассылка запущена!</b>\n\n"
        f"👥 Получателей: <b>{total_users}</b>\n"
        f"📝 Текст: <i>{message_text[:100]}{'...' if len(message_text) > 100 else ''}</i>\n\n"
        f"<i>Отчёт будет отправлен после завершения</i>",
        parse_mode="HTML"
    )
    sent_count = 0
    failed_count = 0
    blocked_count = 0
    for user_id, user_data in known_users.items():
        try:
            username = user_data.get("username", "нет")
            await bot.send_message(chat_id=user_id, text=f"💥 {message_text}", parse_mode="HTML")
            sent_count += 1
            logger.info(f"📤 Рассылка: отправлено пользователю {user_id} (@{username})")
            await asyncio.sleep(0.1)
        except Exception as e:
            error_str = str(e).lower()
            if "blocked" in error_str or "bot was blocked" in error_str:
                blocked_count += 1
                logger.warning(f"🚫 Рассылка: пользователь {user_id} заблокировал бота")
            else:
                failed_count += 1
                logger.error(f"❌ Рассылка: ошибка отправки пользователю {user_id}: {e}")
    report = (
        f"{EMOJI['check']} <b>Рассылка завершена!</b>\n\n"
        f"📊 <b>Статистика:</b>\n"
        f"✅ Отправлено: <b>{sent_count}</b>\n"
        f"🚫 Заблокировано: <b>{blocked_count}</b>\n"
        f"❌ Ошибок: <b>{failed_count}</b>\n"
        f"👥 Всего: <b>{total_users}</b>\n\n"
        f"📝 Текст: <i>{message_text[:100]}{'...' if len(message_text) > 100 else ''}</i>"
    )
    await m.answer(report, parse_mode="HTML")
    logger.info(f"📊 Рассылка завершена: {sent_count}/{total_users} успешно")

@dp.message(Command("block"))
async def cmd_block(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        return
    parts = m.text.split()
    if len(parts) < 2:
        await m.answer(
            f"{EMOJI['warning']} <b>Использование:</b>\n"
            f"<code>/block &lt;user_id&gt;</code>\n\n"
            f"<b>Пример:</b>\n"
            f"<code>/block 123456789</code>\n\n"
            f"<i>Используй /users чтобы узнать ID</i>",
            parse_mode="HTML"
        )
        return
    try:
        target_user_id = int(parts[1])
        if target_user_id not in known_users:
            await m.answer(f"{EMOJI['warning']} Пользователь <code>{target_user_id}</code> не найден в базе.", parse_mode="HTML")
            return
        known_users[target_user_id]["blocked"] = True
        save_users()
        user_info = known_users[target_user_id]
        username = user_info.get("username", "нет")
        name = user_info.get("full_name", "Unknown")
        await m.answer(
            f"{EMOJI['check']} <b>Пользователь заблокирован!</b>\n\n"
            f"👤 {name} (@{username})\n"
            f"🆔 ID: <code>{target_user_id}</code>\n\n"
            f"<i>Теперь его сообщения будут игнорироваться</i>",
            parse_mode="HTML"
        )
        logger.info(f"🚫 Заблокирован пользователь {target_user_id} ({name})")
    except ValueError:
        await m.answer(f"{EMOJI['error']} Неверный формат user_id. Используй числа.", parse_mode="HTML")
    except Exception as e:
        logger.error("Ошибка блокировки: " + str(e))
        await m.answer(f"{EMOJI['error']} Ошибка: {str(e)[:100]}", parse_mode="HTML")

@dp.message(Command("unblock"))
async def cmd_unblock(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        return
    parts = m.text.split()
    if len(parts) < 2:
        await m.answer(
            f"{EMOJI['warning']} <b>Использование:</b>\n"
            f"<code>/unblock &lt;user_id&gt;</code>\n\n"
            f"<b>Пример:</b>\n"
            f"<code>/unblock 123456789</code>",
            parse_mode="HTML"
        )
        return
    try:
        target_user_id = int(parts[1])
        if target_user_id not in known_users:
            await m.answer(f"{EMOJI['warning']} Пользователь <code>{target_user_id}</code> не найден в базе.", parse_mode="HTML")
            return
        known_users[target_user_id]["blocked"] = False
        save_users()
        user_info = known_users[target_user_id]
        username = user_info.get("username", "нет")
        name = user_info.get("full_name", "Unknown")
        await m.answer(
            f"{EMOJI['check']} <b>Пользователь разблокирован!</b>\n\n"
            f"👤 {name} (@{username})\n"
            f"🆔 ID: <code>{target_user_id}</code>\n\n"
            f"<i>Теперь его сообщения будут обрабатываться</i>",
            parse_mode="HTML"
        )
        logger.info(f"✅ Разблокирован пользователь {target_user_id} ({name})")
    except ValueError:
        await m.answer(f"{EMOJI['error']} Неверный формат user_id. Используй числа.", parse_mode="HTML")
    except Exception as e:
        logger.error("Ошибка разблокировки: " + str(e))
        await m.answer(f"{EMOJI['error']} Ошибка: {str(e)[:100]}", parse_mode="HTML")

@dp.message(Command("blocked"))
async def cmd_blocked(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        return
    blocked_users = [(uid, data) for uid, data in known_users.items() if data.get("blocked", False)]
    if not blocked_users:
        await m.answer(f"{EMOJI['info']} Нет заблокированных пользователей.", parse_mode="HTML")
        return
    txt = f"{EMOJI['lock']} <b>Заблокированные ({len(blocked_users)}):</b>\n\n"
    for user_id, data in blocked_users:
        name = data.get("full_name", "Unknown")
        username = data.get("username", "нет")
        first = datetime.fromtimestamp(data["first_seen"], tz=timezone(timedelta(hours=3))).strftime("%d.%m")
        txt += f"🆔 <code>{user_id}</code> — {name} (@{username}) | 📅 {first}\n"
    txt += f"\n<i>Используй /unblock &lt;id&gt; чтобы разблокировать</i>"
    await m.answer(txt, parse_mode="HTML")

@dp.message(Command("allowai"))
async def cmd_allowai(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        return
    parts = m.text.split()
    if len(parts) < 2:
        await m.answer(f"{EMOJI['info']} Используй: <code>/allowai &lt;user_id&gt;</code>", parse_mode="HTML")
        return
    try:
        new_user_id = int(parts[1])
        allowed_ai_users.add(new_user_id)
        try:
            user = await bot.get_chat(new_user_id)
            name = user.full_name
            username = f"@{user.username}" if user.username else "без ника"
        except:
            name = "Unknown"
            username = "Unknown"
        await m.answer(
            f"{EMOJI['check']} <b>Пользователь добавлен!</b>\n\n"
            f"👤 {safe_html_text(name)} ({username})\n"
            f"🆔 ID: <code>{new_user_id}</code>\n\n"
            f"<i>Теперь может использовать /ai</i>",
            parse_mode="HTML"
        )
        logger.info(f"✅ Добавлен доступ к /ai для {new_user_id} ({name})")
    except ValueError:
        await m.answer(f"{EMOJI['error']} Неверный формат ID. Используй числа.", parse_mode="HTML")
    except Exception as e:
        await m.answer(f"{EMOJI['error']} Ошибка: {safe_html_text(str(e)[:200])}", parse_mode="HTML")

@dp.message(Command("aiallowed"))
async def cmd_aiallowed(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        return
    if not allowed_ai_users:
        await m.answer(f"{EMOJI['info']} Список пуст", parse_mode="HTML")
        return
    txt = f"{EMOJI['lock']} <b>Доступ к /ai ({len(allowed_ai_users)}):</b>\n\n"
    for uid in list(allowed_ai_users)[:20]:
        try:
            user = await bot.get_chat(uid)
            name = user.full_name
            username = f"@{user.username}" if user.username else ""
            txt += f"• <code>{uid}</code> — {safe_html_text(name)} {username}\n"
        except:
            txt += f"• <code>{uid}</code> — Unknown\n"
    if len(allowed_ai_users) > 20:
        txt += f"\n<i>...и ещё {len(allowed_ai_users) - 20} пользователей</i>"
    await m.answer(txt, parse_mode="HTML")

@dp.message(Command("ai"))
async def cmd_ai(m: Message):
    user_id = m.from_user.id
    if not is_user_allowed(user_id, allowed_ai_users):
        logger.warning(f"🚫 Доступ к /ai запрещён для пользователя {user_id}")
        await m.answer(
            f"{EMOJI['lock']} <b>Доступ запрещён</b>\n\n"
            f"<i>Эта команда доступна только авторизованным пользователям</i>",
            parse_mode="HTML"
        )
        return

    # Если уже в режиме диалога — завершаем
    if user_id in ai_conversations:
        del ai_conversations[user_id]
        await m.answer(
            f"{EMOJI['check']} <b>Диалог с AI завершён</b>\n\n"
            f"<i>История очищена. Используй /ai чтобы начать новый разговор</i>",
            parse_mode="HTML"
        )
        logger.info(f"🛑 AI-диалог завершён для пользователя {user_id}")
        return

    command_text = m.text or ""
    prompt = command_text.split(maxsplit=1)[1] if len(command_text.split()) > 1 else ""
    if not prompt and m.caption:
        caption_text = m.caption.strip()
        caption_parts = caption_text.split(maxsplit=1)
        if caption_parts and caption_parts[0].lower().startswith("/ai"):
            prompt = caption_parts[1].strip() if len(caption_parts) > 1 else ""

    # 1. /ai с прикреплённым фото: одноразовый vision-запрос
    if m.photo:
        status_msg = await m.answer(f"{EMOJI['brain']} <i>Начинаю анализ...</i>", parse_mode="HTML")
        
        async def _do_vision_single():
            photo_result = await telegram_photo_to_data_url(m)
            if not photo_result:
                return {"success": False, "error": "Не удалось скачать изображение."}
            image_data, image_mime = photo_result
            req_prompt = prompt or (m.caption or "").strip() or "Проанализируй это изображение и опиши, что на нём изображено."
            return await ask_ai_http(req_prompt, image_data=image_data, image_mime=image_mime, allow_vision_fallback=True)

        result = await run_with_animation(status_msg, VISION_PHRASES, _do_vision_single())
        
        if result["success"]:
            answer_md = result["text"]
            if result.get("fallback"):
                answer_md += f"\n\n*🖼️ Текущая модель не поддержала изображение. Использована: {result.get('model_used', 'vision-модель')}*"
            await send_ai_answer(m, status_msg, "✨ **AI:**\n\n" + answer_md)
        
        else:
            await status_msg.edit_text(f"{EMOJI['error']} Не удалось обработать изображение.\n\n<i>{safe_html_text(result['error'])}</i>", parse_mode="HTML")
        return

    # 2. Если есть текст — одноразовый запрос
    if prompt:
        status_msg = await m.answer(f"{EMOJI['brain']} <i>Начинаю думать...</i>", parse_mode="HTML")
        
        async def _do_ai_single():
            return await ask_ai_http(prompt)
            
        result = await run_with_animation(status_msg, THINKING_PHRASES, _do_ai_single())
        
        if result["success"]:
            await send_ai_answer(m, status_msg, "✨ **AI:**\n\n" + result["text"])
            logger.info(f"🤖 AI: '{prompt[:50]}...' → ответ ({len(result['text'])} символов)")
        else:
            await status_msg.edit_text(f"{EMOJI['error']} Не удалось получить ответ. Попробуй ещё раз позже.", parse_mode="HTML")
            logger.warning(f"⚠️ AI ошибка после {AI_MAX_RETRIES} попыток: {result['error']}")
        return

    # 3. Начинаем режим диалога (без промпта)
    ai_conversations[user_id] = []
    model_display = AVAILABLE_AI_MODELS.get(current_ai_model, {}).get("display", current_ai_model)
    await m.answer(
        f"{EMOJI['brain']} <b>Режим диалога с AI включён</b>\n\n"
        f"🤖 Модель: <b>{model_display}</b>\n"
        f"💬 Просто пиши сообщения — я буду отвечать с учётом контекста.\n\n"
        f"<i>Напиши /ai ещё раз чтобы завершить разговор</i>",
        parse_mode="HTML"
    )
    logger.info(f"🟢 AI-диалог начат для пользователя {user_id}")


# ================= ДИНАМИЧЕСКАЯ ЗАГРУЗКА МОДЕЛЕЙ =================
async def refresh_available_models():
    """Загружает список моделей из FreeLLM API /models и обновляет AVAILABLE_AI_MODELS."""
    global AVAILABLE_AI_MODELS
    if not freellmapi_session or not FREELLMAPI_API_KEY:
        logger.warning("⚠️ FreeLLM API не инициализирован — используем статический список моделей")
        AVAILABLE_AI_MODELS = STATIC_AI_MODELS.copy()
        return
    try:
        def _get():
            r = freellmapi_session.get(FREELLMAPI_MODELS_URL, timeout=15)
            if r.status_code == 200:
                return r.json()
            logger.warning(f"⚠️ /models вернул {r.status_code}: {r.text[:200]}")
            return None
        data = await asyncio.to_thread(_get)
        if not data or "data" not in data:
            logger.warning("⚠️ Неверный ответ от /models — используем статический список")
            AVAILABLE_AI_MODELS = STATIC_AI_MODELS.copy()
            return
        raw_models = data.get("data", [])
        new_models = {}
        # Сначала добавляем auto (роутер), если API его не вернул
        if "auto" in STATIC_AI_MODELS:
            new_models["auto"] = STATIC_AI_MODELS["auto"]
        for m in raw_models:
            model_id = m.get("id", "")
            if not model_id:
                continue
            key = model_id.lower()
            if key in STATIC_AI_MODELS:
                new_models[key] = STATIC_AI_MODELS[key]
            else:
                # Автоматическое описание для неизвестной модели
                new_models[key] = {
                    "name": model_id,
                    "display": f"🤖 {model_id}",
                    "desc": "Модель из FreeLLM API",
                    "temp": 0.7,
                    "max_tokens": 8192
                }
        if new_models:
            AVAILABLE_AI_MODELS = new_models
            logger.info(f"✅ Загружено {len(AVAILABLE_AI_MODELS)} моделей из FreeLLM API")
        else:
            logger.warning("⚠️ API вернул пустой список моделей — используем статический")
            AVAILABLE_AI_MODELS = STATIC_AI_MODELS.copy()
    except Exception as e:
        logger.warning(f"⚠️ Ошибка загрузки моделей из API: {e} — используем статический список")
        AVAILABLE_AI_MODELS = STATIC_AI_MODELS.copy()

async def fetch_available_models() -> set[str]:
    if not freellmapi_session or not FREELLMAPI_API_KEY:
        return set()
    try:
        def _get():
            r = freellmapi_session.get(FREELLMAPI_MODELS_URL, timeout=15)
            if r.status_code == 200:
                data = r.json()
                return {m.get("id", "") for m in data.get("data", [])}
            return set()
        return await asyncio.to_thread(_get)
    except Exception as e:
        logger.warning(f"⚠️ Не удалось получить список моделей FreeLLM API: {e}")
        return set()

async def ping_model(model_name: str) -> tuple[bool, float]:
    if not freellmapi_session or not FREELLMAPI_API_KEY:
        return False, 0.0
    payload = {
        "model": model_name,
        "messages": [{"role": "user", "content": "ping"}],
        "max_tokens": 1,
        "temperature": 0,
    }
    start = time.time()
    try:
        def _post():
            return freellmapi_session.post(FREELLMAPI_CHAT_URL, json=payload, timeout=10)
        r = await asyncio.wait_for(asyncio.to_thread(_post), timeout=12)
        elapsed = time.time() - start
        if r.status_code == 200:
            return True, elapsed
        elif r.status_code in (429, 402):
            return True, elapsed
        else:
            return False, elapsed
    except asyncio.TimeoutError:
        return False, time.time() - start
    except Exception as e:
        logger.debug(f"Ping error {model_name}: {e}")
        return False, 0.0


@dp.message(Command("refreshmodels"))
async def cmd_refreshmodels(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        return
    status = await m.answer(f"{EMOJI['settings']} Обновляю список моделей из FreeLLM API...", parse_mode="HTML")
    await refresh_available_models()
    model_keys = list(AVAILABLE_AI_MODELS.keys())
    # Формируем список моделей, разбивая на строки чтобы не превысить лимит
    model_lines = []
    for k in model_keys:
        info = AVAILABLE_AI_MODELS.get(k, {})
        current = "✅" if k == current_ai_model else "•"
        model_lines.append(f"{current} <code>{k}</code> — {info.get('display', k)}")

    txt = f"{EMOJI['check']} <b>Список моделей обновлён!</b>\n\n"
    txt += f"📊 Доступно: <b>{len(model_keys)}</b> моделей\n\n"
    txt += "\n".join(model_lines)
    txt += f"\n\n<i>Используй /model &lt;ключ&gt; чтобы выбрать модель</i>"
    await send_long_message(m, txt, parse_mode="HTML")
    logger.info(f"🔄 Список моделей обновлён вручную: {len(model_keys)} моделей")





@dp.message(Command("model"))
async def cmd_model(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        await m.answer(f"{EMOJI['lock']} Только для владельца", parse_mode="HTML")
        return
    global current_ai_model
    parts = m.text.split()
    if len(parts) < 2:
        txt = f"{EMOJI['settings']} <b>Доступные AI-модели (FreeLLM API):</b>\n\n"
        for key, info in AVAILABLE_AI_MODELS.items():
            current = "✅ " if key == current_ai_model else "• "
            txt += f"{current}{info['display']}\n"
            txt += f"   <i>{info['desc']}</i>\n"
            txt += f"   <code>/model {key}</code>\n\n"
        txt += f"<b>Текущая:</b> <code>{current_ai_model}</code>\n"
        txt += f"<i>Используй /model &lt;ключ&gt; чтобы сменить. При смене модель будет проверена автоматически.</i>"
        await send_long_message(m, txt, parse_mode="HTML")
        return
    new_model_key = parts[1].lower()
    if new_model_key not in AVAILABLE_AI_MODELS:
        available = ", ".join(AVAILABLE_AI_MODELS.keys())
        await m.answer(
            f"{EMOJI['error']} <b>Неизвестная модель:</b> <code>{new_model_key}</code>\n\n"
            f"<b>Доступно:</b> <code>{available}</code>\n"
            f"<i>Используй /model без аргумента чтобы увидеть список</i>",
            parse_mode="HTML"
        )
        return
    new_model_info = AVAILABLE_AI_MODELS[new_model_key]
    check_msg = await m.answer(f"{EMOJI['settings']} Проверяю <b>{new_model_info['display']}</b>...", parse_mode="HTML")
    ok, latency = await ping_model(new_model_info["name"])
    if not ok:
        await check_msg.edit_text(
            f"{EMOJI['warning']} <b>Модель недоступна!</b>\n\n"
            f"{new_model_info['display']}\n"
            f"<i>Не удалось получить ответ. Возможно, модель offline или достигнут лимит.</i>\n\n"
            f"<i>Смена отменена. Попробуй другую модель.</i>",
            parse_mode="HTML"
        )
        return
    old_model = current_ai_model
    current_ai_model = new_model_key
    mem_status = ""
    if new_model_key in ai_memory and ai_memory[new_model_key]:
        mem_status = f"\n🧠 <i>Память:</i> <code>{safe_html_text(ai_memory[new_model_key][:50])}...</code>"
    await check_msg.edit_text(
        f"{EMOJI['check']} <b>Модель сменена!</b>\n\n"
        f"🔄 Было: <code>{old_model}</code>\n"
        f"✅ Стало: {new_model_info['display']}\n"
        f"⏱️ Ответ: <b>{latency:.1f}с</b>\n"
        f"📝 <i>{new_model_info['desc']}</i>{mem_status}",
        parse_mode="HTML"
    )
    logger.info(f"🔄 AI-модель сменена: {old_model} → {new_model_key} (ping {latency:.1f}s)")

@dp.message(Command("setmemory"))
async def cmd_setmemory(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        return
    parts = m.text.split(maxsplit=1)
    if len(parts) < 2:
        current_mem = ai_memory.get(current_ai_model, "")
        await m.answer(
            f"{EMOJI['brain']} <b>Память AI (system prompt)</b>\n\n"
            f"🤖 Модель: <b>{AVAILABLE_AI_MODELS.get(current_ai_model, {}).get('display', current_ai_model)}</b>\n"
            f"📝 Текущая память:\n<code>{safe_html_text(current_mem) if current_mem else '(пусто)'}</code>\n\n"
            f"<b>Использование:</b>\n"
            f"<code>/setmemory Отвечай кратко и по делу</code>\n"
            f"<code>/setmemory Ты эксперт по Python</code>\n\n"
            f"<i>Память будет прикрепляться к каждому запросу как системная инструкция</i>",
            parse_mode="HTML"
        )
        return
    memory_text = parts[1].strip()
    ai_memory[current_ai_model] = memory_text
    save_memory()
    await m.answer(
        f"{EMOJI['check']} <b>Память задана!</b>\n\n"
        f"🤖 Модель: <b>{AVAILABLE_AI_MODELS.get(current_ai_model, {}).get('display', current_ai_model)}</b>\n"
        f"📝 Память: <code>{safe_html_text(memory_text[:200])}{'...' if len(memory_text) > 200 else ''}</code>\n\n"
        f"<i>Теперь каждый запрос к этой модели будет с этой инструкцией</i>",
        parse_mode="HTML"
    )
    logger.info(f"🧠 Память задана для {current_ai_model}: {memory_text[:50]}...")

@dp.message(Command("clearmemory"))
async def cmd_clearmemory(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        return
    if current_ai_model in ai_memory:
        del ai_memory[current_ai_model]
        save_memory()
        await m.answer(
            f"{EMOJI['check']} <b>Память очищена!</b>\n\n"
            f"🤖 Модель: <b>{AVAILABLE_AI_MODELS.get(current_ai_model, {}).get('display', current_ai_model)}</b>\n\n"
            f"<i>Теперь модель работает без системной инструкции</i>",
            parse_mode="HTML"
        )
        logger.info(f"🧠 Память очищена для {current_ai_model}")
    else:
        await m.answer(f"{EMOJI['info']} Для этой модели память не задана.", parse_mode="HTML")

@dp.message(Command("memory"))
async def cmd_memory(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        return
    if not ai_memory:
        await m.answer(
            f"{EMOJI['info']} <b>Память AI не задана ни для одной модели</b>\n\n"
            f"<i>Используй /setmemory &lt;текст&gt; для текущей модели</i>",
            parse_mode="HTML"
        )
        return
    txt = f"{EMOJI['brain']} <b>Память AI (system prompts):</b>\n\n"
    for key, mem in ai_memory.items():
        info = AVAILABLE_AI_MODELS.get(key, {})
        display = info.get('display', key)
        is_current = " ✅" if key == current_ai_model else ""
        mem_preview = mem[:150] + "…" if len(mem) > 150 else mem
        txt += f"🤖 <b>{display}</b>{is_current}\n"
        txt += f"<code>{safe_html_text(mem_preview)}</code>\n\n"
    await m.answer(txt, parse_mode="HTML")

@dp.message(Command("loglevel"))
async def cmd_loglevel(m: Message):
    if m.from_user.id != OWNER_ID_INT: return
    parts = m.text.split()
    if len(parts) != 2:
        await m.answer(f"{EMOJI['log']} <b>Уровень логов:</b>\n\n<code>/loglevel debug</code> — все логи\n<code>/loglevel info</code> — INFO и выше (рекомендуется)\n<code>/loglevel warning</code> — предупреждения и ошибки\n<code>/loglevel error</code> — только ошибки", parse_mode="HTML")
        return
    level_name = parts[1].upper()
    level_map = {"DEBUG": logging.DEBUG, "ALL": logging.DEBUG, "INFO": logging.INFO, "WARNING": logging.WARNING, "ERROR": logging.ERROR, "CRITICAL": logging.CRITICAL}
    if level_name not in level_map:
        await m.answer(f"{EMOJI['warning']} Неверный уровень. Доступно: debug, info, warning, error", parse_mode="HTML")
        return
    logging.getLogger().setLevel(level_map[level_name])
    if log_handler: log_handler.set_level(level_map[level_name])
    await m.answer(f"{EMOJI['check']} Уровень логов изменён на: <b>{level_name}</b>", parse_mode="HTML")
    logger.info(f"📊 Уровень логов изменён пользователем на: {level_name}")

@dp.message(Command("convert"))
async def cmd_convert_start(m: Message):
    if m.from_user.id != OWNER_ID_INT: await cmd_start(m); return
    awaiting_conversion.add(m.from_user.id)
    await m.answer("🔄 <b>Введите теги для конвертации:</b>\n\nПример: <code>anthro female red_eyes</code>\n\n<i>Отправь теги следующим сообщением</i>", parse_mode="HTML")

@dp.message(lambda m: m.from_user.id in awaiting_conversion)
async def handle_conversion_input(m: Message):
    user_id = m.from_user.id
    if user_id != OWNER_ID_INT: awaiting_conversion.discard(user_id); return
    try:
        result = convert_e621_tags(m.text.strip())
        await m.answer(f"<code>{result}</code>", parse_mode="HTML")
    except Exception as e:
        logger.error("Ошибка конвертации: " + str(e))
        await m.answer(f"{EMOJI['error']} Ошибка", parse_mode="HTML")
    finally: awaiting_conversion.discard(user_id)


@dp.message(Command("say", "tts"))
async def cmd_say(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        return
    parts = m.text.split(maxsplit=1)
    if len(parts) < 2:
        await m.answer(
            f"{EMOJI['info']} <b>Генерация голоса (TTS)</b>\n\n"
            f"<code>/say &lt;текст&gt;</code>\n\n"
            f"<b>Пример:</b>\n"
            f"<code>/say Привет, мир! Как дела?</code>",
            parse_mode="HTML"
        )
        return
    text = parts[1].strip()
    status_msg = await m.answer(f"{EMOJI['brain']} <i>Генерирую аудио...</i>", parse_mode="HTML")
    result = await generate_speech(text)
    if result["success"]:
        voice = BufferedInputFile(file=result["audio_bytes"], filename="speech.mp3")
        await m.answer_voice(voice=voice, caption=f"🗣️ <i>{safe_html_text(text[:100])}</i>", parse_mode="HTML")
        await status_msg.delete()
        logger.info(f"🗣️ TTS сгенерировано: '{text[:50]}...'")
    else:
        await status_msg.edit_text(f"{EMOJI['error']} {result['error']}", parse_mode="HTML")
        logger.warning(f"⚠️ TTS error: {result['error']}")


@dp.message(Command("help"))
async def cmd_help(message: Message):
    uid = message.from_user.id
    owner = uid == OWNER_ID_INT
    ai_ok = is_user_allowed(uid, allowed_ai_users)

    lines = [
        f"{EMOJI['info']} <b>Справка</b>",
        "",
        "<b>Общие команды:</b>",
        "/start — запустить бота / показать меню",
        "/help — эта справка",
    ]

    if ai_ok:
        lines.extend([
            "/ai — начать или завершить диалог с AI",
            "/ai <code>&lt;текст&gt;</code> — одноразовый запрос к AI",
            "В режиме /ai можно отправлять фото и голосовые сообщения",
        ])
    else:
        lines.append("/ai — только для разрешённых пользователей")

    if owner:
        lines.extend([
            "",
            "<b>LoRA / Lynther:</b>",
            "/check — запустить поиск лор на сайте",
            "/export [en] — выгрузить последний поиск файлом",
            "/status — показать текущие настройки и статус бота",
            "/setdays <code>&lt;N&gt;</code> — задать минимальный порог дней без использования",
            "/addtag <code>&lt;тег1, тег2&gt;</code> — добавить теги",
            "/rmtag <code>&lt;тег1, тег2|all&gt;</code> — удалить теги",
            "/tags — показать текущие теги",

            "",
            "<b>AI / FreeLLM:</b>",
            "/model [ключ] — список AI-моделей или сменить модель",
            "/refreshmodels — обновить список моделей из FreeLLM API",
            "/setmemory <code>&lt;текст&gt;</code> — задать память / system prompt для текущей модели",
            "/clearmemory — очистить память текущей модели",
            "/memory — показать память всех моделей",
            "/say <code>&lt;текст&gt;</code> — озвучить текст через TTS",
            "/tts <code>&lt;текст&gt;</code> — то же, что /say",
            "/convert — конвертировать теги e621",

            "",
            "<b>Пользователи:</b>",
            "/users — список пользователей",
            "/write <code>&lt;user_id&gt; &lt;текст&gt;</code> — написать пользователю от имени бота",
            "/broadcast <code>&lt;текст&gt;</code> — рассылка всем пользователям",
            "/block <code>&lt;user_id&gt;</code> — заблокировать пользователя",
            "/unblock <code>&lt;user_id&gt;</code> — разблокировать пользователя",
            "/blocked — список заблокированных пользователей",
            "/allowai <code>&lt;user_id&gt;</code> — выдать доступ к /ai",
            "/aiallowed — список пользователей с доступом к /ai",

            "",
            "<b>Служебное:</b>",
            "/loglevel <code>&lt;debug|info|warning|error&gt;</code> — изменить уровень логов",
            "/stop <code>&lt;пароль&gt;</code> — остановить бота",
        ])

    text = "\n".join(lines)
    await send_long_message(message, text, parse_mode="HTML")

@dp.message(Command("check"))
async def cmd_check(message: Message):
    global last_search_results, last_search_meta

    if message.from_user.id != OWNER_ID_INT:
        return

    if not bot_running:
        await message.answer(
            EMOJI["error"] + " Бот остановлен.",
            parse_mode="HTML",
        )
        return

    user_id = message.from_user.id
    settings = get_settings(user_id)

    if settings.get("is_checking"):
        await message.answer(
            EMOJI["lock"] + " Проверка уже запущена!",
            parse_mode="HTML",
        )
        return

    can_use, remaining = check_cooldown(user_id)
    if not can_use:
        await message.answer(
            EMOJI["clock"] + f" Кулдаун! Повтори через <b>{remaining}</b> сек.",
            parse_mode="HTML",
        )
        return

    # Сначала проверяем, жив ли сайт.
    try:
        await ensure_site_available()
    except SiteUnavailableError as e:
        await message.answer(
            f"{EMOJI['error']} Сайт недоступен: {safe_html_text(str(e)[:200])}",
            parse_mode="HTML",
        )
        return

    try:
        update_settings(user_id, is_checking=True)

        await message.answer(
            EMOJI["search"] + " Поиск запущен...",
            parse_mode="HTML",
        )

        min_days, tags = settings["min_days"], settings["tags"]

        if tags:
            all_loras, total_pages = [], 0
            for tag in tags:
                loras, pages = await find_loras_by_tag(tag, min_days)
                all_loras.extend(loras)
                total_pages += pages
        else:
            all_loras, total_pages = await find_all_loras(min_days)

        if not all_loras:
            await message.answer(EMOJI["check"] + " Лоры не найдены.")
            update_settings(user_id, last_check=time.time())
            return

        all_loras.sort(key=lambda x: x["days"], reverse=True)

        if len(all_loras) > EXPORT_THRESHOLD:
            await message.answer(
                EMOJI["file"] + f" Лор много (<b>{len(all_loras)}</b>), отправляю файлом...",
                parse_mode="HTML",
            )
            await send_loras_as_file(message, all_loras, total_pages, min_days, tags)
        else:
            await send_loras_to_chat(message, all_loras, total_pages)

        search_timestamp = datetime.now(timezone(timedelta(hours=3)))

        last_search_results = all_loras.copy()
        last_search_meta = {
            "min_days": min_days,
            "tags": tags.copy(),
            "pages": total_pages,
            "timestamp": search_timestamp,
            "requested_by": message.from_user.id,
            "requested_by_username": message.from_user.username,
            "requested_by_name": message.from_user.full_name,
        }

        logger.info(f"💾 Сохранено {len(all_loras)} лор в кэш для /export")
        update_settings(user_id, last_check=time.time())
        logger.info("✅ Поиск завершён: " + str(len(all_loras)) + " лор")

    except SiteUnavailableError as e:
        await message.answer(
            f"{EMOJI['error']} Сайт недоступен во время поиска: {safe_html_text(str(e)[:200])}",
            parse_mode="HTML",
        )

    except Exception as e:
        logger.error("❌ Ошибка в /check: " + str(e), exc_info=True)
        await message.answer(
            EMOJI["error"] + " Ошибка: " + str(e)[:100],
            parse_mode="HTML",
        )

    finally:
        update_settings(user_id, is_checking=False)

@dp.message(Command("setdays"))
async def cmd_setdays(message: Message):
    if message.from_user.id != OWNER_ID_INT: return
    parts = message.text.split()
    if len(parts) != 2 or not parts[1].isdigit() or int(parts[1]) < 0:
        await message.answer(EMOJI["warning"] + " Используй: <code>/setdays &lt;число&gt;</code>", parse_mode="HTML"); return
    update_settings(message.from_user.id, min_days=int(parts[1]))
    days_text = "все лоры" if int(parts[1])==0 else ">=" + parts[1] + " дней"
    await message.answer(EMOJI["check"] + f" Порог: <b>{days_text}</b>", parse_mode="HTML")

@dp.message(Command("addtag"))
async def cmd_addtag(message: Message):
    if message.from_user.id != OWNER_ID_INT:
        return

    # Поддерживает несколько тегов через запятую:
    # /addtag loonie, anime, yorn
    raw = message.text.partition(" ")[2].strip()
    if not raw:
        await message.answer(
            EMOJI["warning"] + " Используй: <code>/addtag loonie, anime, yorn</code>",
            parse_mode="HTML",
        )
        return

    tags_to_add = [tag.strip().lower() for tag in raw.split(",") if tag.strip()]
    if not tags_to_add:
        await message.answer(
            EMOJI["warning"] + " Теги должны быть разделены запятыми: <code>/addtag loonie, anime, yorn</code>",
            parse_mode="HTML",
        )
        return

    settings = get_settings(message.from_user.id)
    existing = {tag.lower() for tag in settings["tags"]}
    added = []
    skipped = []

    for tag in tags_to_add:
        if tag in existing:
            skipped.append(tag)
            continue
        settings["tags"].append(tag)
        existing.add(tag)
        added.append(tag)

    update_settings(message.from_user.id, tags=settings["tags"])

    parts = []
    if added:
        parts.append("Добавлены: <b>" + ", ".join(added) + "</b>")
    if skipped:
        parts.append("Уже были: <b>" + ", ".join(skipped) + "</b>")
    parts.append("Текущие: " + (", ".join(settings["tags"]) if settings["tags"] else "нет"))

    await message.answer(EMOJI["check"] + " " + "\n".join(parts), parse_mode="HTML")

@dp.message(Command("rmtag"))
async def cmd_rmtag(message: Message):
    if message.from_user.id != OWNER_ID_INT:
        return

    # Поддерживает несколько тегов через запятую и /rmtag all для удаления всех.
    # Например: /rmtag loonie, anime, yorn
    raw = message.text.partition(" ")[2].strip()
    if not raw:
        await message.answer(
            EMOJI["warning"] + " Используй: <code>/rmtag loonie, anime</code> или <code>/rmtag all</code>",
            parse_mode="HTML",
        )
        return

    settings = get_settings(message.from_user.id)

    if raw.lower() == "all":
        removed_count = len(settings["tags"])
        settings["tags"] = []
        update_settings(message.from_user.id, tags=[])
        await message.answer(
            EMOJI["check"] + f" Удалены все теги: <b>{removed_count}</b>. Текущие: <b>нет</b>",
            parse_mode="HTML",
        )
        return

    tags_to_remove = [tag.strip().lower() for tag in raw.split(",") if tag.strip()]
    if not tags_to_remove:
        await message.answer(
            EMOJI["warning"] + " Теги должны быть разделены запятыми: <code>/rmtag loonie, anime, yorn</code>",
            parse_mode="HTML",
        )
        return

    remove_set = set(tags_to_remove)
    removed = []
    not_found = []
    remaining = []

    for tag in settings["tags"]:
        if tag.lower() in remove_set:
            removed.append(tag)
        else:
            remaining.append(tag)

    found_lower = {tag.lower() for tag in removed}
    not_found = [tag for tag in tags_to_remove if tag not in found_lower]

    settings["tags"] = remaining
    update_settings(message.from_user.id, tags=settings["tags"])

    parts = []
    if removed:
        parts.append("Удалены: <b>" + ", ".join(removed) + "</b>")
    if not_found:
        parts.append("Не найдены: <b>" + ", ".join(not_found) + "</b>")
    parts.append("Текущие: " + (", ".join(settings["tags"]) if settings["tags"] else "нет"))

    await message.answer(EMOJI["check"] + " " + "\n".join(parts), parse_mode="HTML")

@dp.message(Command("tags"))
async def cmd_tags(message: Message):
    if message.from_user.id != OWNER_ID_INT: return
    settings = get_settings(message.from_user.id)
    if not settings["tags"]: await message.answer(EMOJI["tag"] + " <b>Теги:</b>\n<i>нет</i>\n\nИспользуй /addtag &lt;тег&gt;", parse_mode="HTML"); return
    txt = EMOJI["tag"] + " <b>Теги:</b>\n" + "\n".join(f"{i}. <code>{t}</code>" for i,t in enumerate(settings["tags"], 1))
    await message.answer(txt, parse_mode="HTML")

@dp.message(Command("export"))
async def cmd_export(m: Message):
    if m.from_user.id != OWNER_ID_INT:
        return
    global last_search_results, last_search_meta
    if not last_search_results or not last_search_meta:
        await m.answer(
            f"{EMOJI['warning']} Нет данных для экспорта.\n"
            f"Сначала выполните <code>/check</code> с результатом &lt;50 лор.",
            parse_mode="HTML"
        )
        return
    export_language = "en" if (m.text or "").strip().lower().endswith(" en") else "ru"
    content = make_export_file(last_search_results, language=export_language)
    timestamp = last_search_meta["timestamp"].strftime("%Y%m%d_%H%M")
    filename = f"loonie_export_{timestamp}.txt"
    file = BufferedInputFile(file=content, filename=filename)
    caption = f"{PREMIUM_EMOJI['sparkle']} <b>Экспорт лор</b>\n"
    caption += f"📅 {last_search_meta['timestamp'].strftime('%d.%m %H:%M')} МСК\n"
    caption += f"📊 Лор: {len(last_search_results)}\n"
    caption += f"🎯 Порог: >= {last_search_meta['min_days']} дней"
    if last_search_meta["tags"]:
        caption += f"\n🏷️ Теги: {', '.join(last_search_meta['tags'])}"
    caption += f"\n\n<i>Файл готов к использованию с /dellora</i>"
    await m.answer_document(document=file, caption=caption, parse_mode="HTML")
    logger.info(f"📤 Экспортировано {len(last_search_results)} лор в файл {filename}")

@dp.message(Command("status"))
async def cmd_status(message: Message):
    if message.from_user.id != OWNER_ID_INT: 
        return
    settings = get_settings(message.from_user.id)
    moscow_time = datetime.now(timezone(timedelta(hours=3))).strftime('%Y-%m-%d %H:%M:%S')
    txt = f"{EMOJI['settings']} <b>Настройки:</b>\n🕐 МСК {moscow_time}\n"
    txt += EMOJI["days"] + f" Порог: <b>{('все лоры' if settings['min_days']==0 else '>=' + str(settings['min_days']) + ' дней')}</b>\n"
    txt += EMOJI["tag"] + f" Теги: <b>{(', '.join(settings['tags']) if settings['tags'] else 'нет (все лоры)')}</b>\n"
    can_use, remaining = check_cooldown(message.from_user.id)
    txt += EMOJI["check" if bot_running else "stop"] + f" Бот: <b>{'Активен' if bot_running else 'ОСТАНОВЛЕН'}</b>"
    txt += f"\n👥 Пользователей: <b>{len(known_users)}</b>"
    if log_handler: 
        txt += f"\n📊 Лог-уровень: <b>{logging.getLevelName(log_handler.min_level)}</b>"
    model_info = AVAILABLE_AI_MODELS.get(current_ai_model, {})
    txt += f"\n🤖 AI модель: <b>{model_info.get('display', current_ai_model)}</b>"
    txt += f"\n   <i>{model_info.get('desc', '')}</i>"
    mem = ai_memory.get(current_ai_model, "")
    if mem:
        txt += f"\n🧠 Память: <code>{safe_html_text(mem[:40])}{'...' if len(mem) > 40 else ''}</code>"
    await message.answer(txt, parse_mode="HTML")

@dp.message(Command("stop"))
async def cmd_stop(message: Message):
    if message.from_user.id != OWNER_ID_INT: return
    parts = message.text.split()
    if len(parts) != 2 or parts[1] != STOP_PASSWORD:
        await message.answer(EMOJI["stop"] + f" Используй: <code>/stop {STOP_PASSWORD}</code>", parse_mode="HTML"); return
    global bot_running
    bot_running = False
    await message.answer(EMOJI["stop"] + " <b>БОТ ОСТАНОВЛЕН!</b>\nНапиши /start для запуска.", parse_mode="HTML")
    logger.warning("🛑 Бот остановлен владельцем")

@dp.message(Command("start"))
async def cmd_start(m: Message):
    if m.from_user.id == OWNER_ID_INT:
        global bot_running
        if not bot_running: bot_running = True; logger.info("🔄 Bot resumed by owner")
        await m.answer(f"{EMOJI['check']} <b>Бот активен!</b>\n/help — команды", parse_mode="HTML")
        return
    ru = "🇷🇺 Если есть вопросы или что-то подобное — пишите, отвечу по возможности! "
    en = "🇬🇧 If you have questions or anything like that — write, I'll respond if possible! "
    await m.answer(ru + "\n\n" + en, parse_mode="HTML")

@fallback_router.message()
async def silent_ignore(message: Message):
    if message.from_user.id != OWNER_ID_INT:
        ru = "🇷🇺 Если есть вопросы или что-то подобное — пишите, отвечу по возможности! "
        en = "🇬🇧 If you have questions or anything like that — write, I'll respond if possible! "
        await message.answer(ru + "\n\n" + en, parse_mode="HTML")
        return
    await message.answer(EMOJI["info"] + " Неизвестная команда. /help — справка", parse_mode="HTML")

# ================= INLINE AI MODE =================
def parse_ai_inline_query(user_input: str) -> tuple[str, str]:
    mode = "ask"
    text = user_input.strip()
    if ":" in text:
        parts = text.split(":", 1)
        mode = parts[0].strip().lower()
        text = parts[1].strip() if len(parts) > 1 else ""
    return mode, text

@dp.inline_query()
async def inline_search(query: InlineQuery):
    user = query.from_user
    user_input = query.query.strip()
    logger.info(f"🔍 Inline: user_id={user.id} username=@{user.username or 'none'} query='{user_input}'")

    # === РЕЗУЛЬТАТ С ИНФОЙ О ПОЛЬЗОВАТЕЛЕ ===
    user_info_lines = [f"👤 <b>Пользователь:</b>"]
    user_info_lines.append(f"🆔 ID: <code>{user.id}</code>")
    if user.username:
        user_info_lines.append(f"📛 @{user.username}")
    user_info_lines.append(f"📝 {safe_html_text(user.full_name)}")
    user_info_text = "\n".join(user_info_lines)

    results = [
        InlineQueryResultArticle(
            id="user_info",
            title=f"👤 Твой профиль  |  ID: {user.id}",
            description=f"@{user.username or 'нет ника'}  |  {user.full_name[:30]}",
            thumbnail_url="https://cdn-icons-png.flaticon.com/512/149/149071.png",
            thumbnail_width=128,
            thumbnail_height=128,
            input_message_content=InputTextMessageContent(
                message_text=user_info_text,
                parse_mode="HTML"
            ),
        )
    ]

    # === AI-РЕЖИМЫ (если запрос короткий) ===
    if len(user_input) < 2:
        results.extend([
            InlineQueryResultArticle(
                id="mode_ask",
                title="❓ Спросить AI",
                description="Задать вопрос нейросети",
                thumbnail_url="https://img.magnific.com/free-photo/closeup-shot-cute-fox-lying-ground-with-fallen-autumn-leaves_181624-32660.jpg?semt=ais_hybrid&w=740&q=80",
                thumbnail_width=300,
                thumbnail_height=300,
                input_message_content=InputTextMessageContent(message_text="❓ Напиши вопрос после выбора..."),
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                    [InlineKeyboardButton(text="✍️ Задать вопрос", switch_inline_query_current_chat="ask: ")]
                ]),
            ),
            InlineQueryResultArticle(
                id="mode_explain",
                title="📚 Объяснить AI",
                description="Объяснить текст просто",
                thumbnail_url="https://99px.ru/sstorage/53/2022/10/mid_345671_479468.jpg",
                thumbnail_width=300,
                thumbnail_height=300,
                input_message_content=InputTextMessageContent(message_text="📚 Введи текст для объяснения..."),
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                    [InlineKeyboardButton(text="✍️ Ввести текст", switch_inline_query_current_chat="explain: ")]
                ]),
            ),
        ])
        await query.answer(results=results, cache_time=30, is_personal=True)
        return

    # === AI-ЗАПРОС С ТЕКСТОМ ===
    mode, text = parse_ai_inline_query(user_input)
    if not text:
        results.append(
            InlineQueryResultArticle(
                id=f"prompt_{mode}",
                title="✍️ Введи текст",
                description="Продолжи писать после режима...",
                thumbnail_url="https://99px.ru/sstorage/53/2018/12/mid_245780_602075.jpg",
                thumbnail_width=300,
                thumbnail_height=300,
                input_message_content=InputTextMessageContent(message_text=f"✍️ Пиши: @{query.bot._me.username if query.bot._me else 'bot'} {mode}: твой текст"),
            )
        )
        await query.answer(results=results, cache_time=0, is_personal=True)
        return

    result_id = f"ai_{query.id}"
    results.append(
        InlineQueryResultArticle(
            id=result_id,
            title="✨ Спросить у AI",
            thumbnail_url="https://st.aestatic.net/items-img-8/R/7/I/L/A39468cbf296f4d35a51de52f5d2e3e3f4.jpeg_960x960.jpg",
            thumbnail_width=300,
            thumbnail_height=300,
            description=text[:64],
            input_message_content=InputTextMessageContent(message_text="⏳ <i>Думаю...</i>", parse_mode="HTML"),
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="⏳ Обновляется...", callback_data="noop")]
            ]),
        )
    )
    await query.answer(results=results, cache_time=0, is_personal=True)


@dp.chosen_inline_result()
async def on_inline_result_chosen(chosen: ChosenInlineResult):
    # Если выбран профиль — ничего не редактируем, он уже готов
    if chosen.result_id == "user_info":
        logger.info(f"👤 Пользователь {chosen.from_user.id} выбрал свой профиль")
        return

    if not chosen.result_id.startswith("ai_"):
        return

    if not chosen.inline_message_id:
        logger.warning("⚠️ Нет inline_message_id — не могу отредактировать сообщение")
        return

    user = chosen.from_user
    mode, text = parse_ai_inline_query(chosen.query)
    if not text:
        logger.warning(f"⚠️ Пустой текст после парсинга chosen.query='{chosen.query}'")
        return

    prompts = {
        "explain": "Объясни просто на русском:",
        "summarize": "Кратко перескажи на русском в 2-3 предложениях:",
        "ask": "Ответь на русском:",
    }
    full_prompt = f"{prompts.get(mode, prompts['ask'])}\n\n{text}"
    logger.info(f"🤖 Запрос к AI (модель {current_ai_model}): mode={mode} text='{text[:60]}' user={user.id}")
    result = await ask_ai_http(full_prompt)

    # Footer с ID/username отправителя
    footer_lines = ["", "─" * 20, f"👤 <b>Запросил:</b> <code>{user.id}</code>"]
    if user.username:
        footer_lines.append(f"📛 @{user.username}")
    footer = "\n".join(footer_lines)
    footer_md = "\n".join(["", "─" * 20, f"👤 **Запросил:** `{user.id}`"] + ([f"📛 @{user.username}"] if user.username else []))

    if result["success"]:
        display_query = text[:400] + "…" if len(text) > 400 else text
        safe_query = safe_html_text(display_query)
        answer = markdown_to_html(result["text"])
        final_text = f"✨ <b>AI:</b>\n\n<b>Запрос:</b> <i>{safe_query}</i>\n\n{answer}{footer}"
        if RICH_FORMAT_ENABLED and _rich_fail_streak < RICH_FAIL_LIMIT:
            answer_md = f"✨ **AI:**\n\n**Запрос:** *{display_query}*\n\n{result['text']}{footer_md}"
            resp = await _tg_api_call("editMessageText", {
                "inline_message_id": chosen.inline_message_id,
                "rich_message": {"markdown": answer_md},
            })
            if resp.get("ok"):
                _rich_ok()
                logger.info(f"✅ Inline-сообщение отредактировано (rich) для user={user.id}")
                return
            _rich_fail()
            logger.warning(f"⚠️ Rich-редактирование inline не удалось: {resp.get('description', '?')}")
    
    else:
        final_text = f"❌ {result['error']}{footer}"

    try:
        await bot.edit_message_text(text=final_text, inline_message_id=chosen.inline_message_id, parse_mode="HTML")
        logger.info(f"✅ Inline-сообщение отредактировано для user={user.id}")
    except Exception as e:
        logger.error(f"❌ Не удалось отредактировать inline-сообщение: {e}")

# ================= MAIN (POLLING) =================
async def main():
    await init_log_bot()
    init_freellmapi_http()
    await refresh_available_models()
    load_forwarded()
    load_users()
    load_settings()
    load_memory()
    moscow_time = datetime.now(timezone(timedelta(hours=3))).strftime('%Y-%m-%d %H:%M:%S')
    logger.info(f"🚀 Bot started! Owner: {OWNER_ID_INT} | Users: {len(known_users)} | Time: МСК {moscow_time}")
    dp.include_router(fallback_router)
    init_nexus(bot, OWNER_ID_INT)
    await start_nexus_watcher(bot, OWNER_ID_INT, logger)
    await dp.start_polling(bot)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("👋 Bot stopped by user")