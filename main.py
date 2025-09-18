
import asyncio
import logging
import os
import tempfile
from pathlib import Path
from typing import Optional, Tuple, Dict, Any, List

import aiohttp
import aiosqlite
from aiogram import Bot, Dispatcher
from aiogram.types import Message, FSInputFile
from aiogram.filters import Command, CommandObject
from aiogram.utils.markdown import hbold, hlink, hcode
from aiogram.client.default import DefaultBotProperties
from dotenv import load_dotenv

# =============================
# Config
# =============================
logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
DB_PATH = os.getenv("DB_PATH", "bot.db")
POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "30"))  # default 30s as requested
TIKWM_BASE = os.getenv("TIKWM_BASE", "https://www.tikwm.com")  # Unofficial JSON endpoint
USER_AGENT = os.getenv("USER_AGENT", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")

# Saving options
SAVE_VIDEOS = os.getenv("SAVE_VIDEOS", "1").strip() not in {"0", "false", "False", ""}
SAVE_DIR = Path(os.getenv("SAVE_DIR", "downloads")).expanduser().resolve()
MAX_VIDEO_MB = float(os.getenv("MAX_VIDEO_MB", "100"))  # safety cap

log = logging.getLogger("tiktok_watcher_bot")

# =============================
# Helpers
# =============================
def normalize_username(raw: str) -> str:
    username = raw.strip().lstrip("@").split("?")[0].strip()
    return username

async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
        CREATE TABLE IF NOT EXISTS subscriptions (
            chat_id    INTEGER NOT NULL,
            username   TEXT NOT NULL,
            PRIMARY KEY(chat_id, username)
        )""")
        await db.execute("""
        CREATE TABLE IF NOT EXISTS last_seen (
            username        TEXT PRIMARY KEY,
            last_video_id   TEXT,
            last_timestamp  INTEGER
        )""")
        await db.commit()

async def add_subscription(chat_id: int, username: str) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("INSERT OR IGNORE INTO subscriptions(chat_id, username) VALUES (?, ?)", (chat_id, username))
        await db.commit()

async def remove_subscription(chat_id: int, username: str) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("DELETE FROM subscriptions WHERE chat_id = ? AND username = ?", (chat_id, username))
        await db.commit()
        return cur.rowcount

async def list_subscriptions(chat_id: int) -> List[str]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT username FROM subscriptions WHERE chat_id = ? ORDER BY username", (chat_id,))
        rows = await cur.fetchall()
        return [r[0] for r in rows]

async def list_all_usernames() -> List[str]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT DISTINCT username FROM subscriptions ORDER BY username")
        rows = await cur.fetchall()
        return [r[0] for r in rows]

async def get_last_seen(username: str) -> Tuple[Optional[str], Optional[int]]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT last_video_id, last_timestamp FROM last_seen WHERE username = ?", (username,))
        row = await cur.fetchone()
        if row:
            return row[0], row[1]
        return None, None

async def set_last_seen(username: str, video_id: Optional[str], ts: Optional[int]) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO last_seen(username, last_video_id, last_timestamp) VALUES(?, ?, ?) "
            "ON CONFLICT(username) DO UPDATE SET last_video_id = excluded.last_video_id, last_timestamp = excluded.last_timestamp",
            (username, video_id, ts)
        )
        await db.commit()

# =============================
# TikTok fetch (unofficial JSON via tikwm.com)
# =============================
async def fetch_latest_video(session: aiohttp.ClientSession, username: str) -> Optional[Dict[str, Any]]:
    """Return dict with keys: id, create_time, desc, cover, play_url, url  or None if not found.
    Uses an unofficial endpoint provided by tikwm.com. This may break or rate-limit; handle errors gracefully.
    """
    url = f"{TIKWM_BASE}/api/user/posts?unique_id={username}&count=10"
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json, text/plain, */*",
        "Referer": "https://www.tikwm.com/"
    }
    try:
        async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=25)) as resp:
            if resp.status != 200:
                log.warning("tikwm status %s for %s", resp.status, username)
                return None
            data = await resp.json(content_type=None)
    except Exception as e:
        log.exception("fetch_latest_video error for %s: %s", username, e)
        return None

    if not isinstance(data, dict) or data.get("code") != 0:
        log.warning("tikwm response not OK for %s: %s", username, data)
        return None

    videos = (data.get("data") or {}).get("videos") or []
    if not videos:
        return None

    v = videos[0]  # newest first
    vid = str(v.get("video_id") or v.get("id") or "")
    if not vid:
        return None
    create_time = int(v.get("create_time") or 0)
    desc = v.get("title") or v.get("desc") or ""
    cover = v.get("cover") or v.get("origin_cover") or None
    # Prefer non-watermarked if available
    play_url = v.get("play") or v.get("wmplay") or None
    video_url = f"https://www.tiktok.com/@{username}/video/{vid}"
    return {
        "id": vid,
        "create_time": create_time,
        "desc": desc,
        "cover": cover,
        "play_url": play_url,
        "url": video_url,
        "username": username,
    }

async def download_with_limit(session: aiohttp.ClientSession, url: str, dest: Path, max_mb: float) -> bool:
    """Stream download to file with a size cap, returns True on success."""
    chunk = 1 << 14  # 16KB
    size = 0
    limit = int(max_mb * 1024 * 1024)
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        async with session.get(url, headers={"User-Agent": USER_AGENT}, timeout=aiohttp.ClientTimeout(total=120)) as r:
            if r.status != 200:
                return False
            with dest.open("wb") as f:
                async for part in r.content.iter_chunked(chunk):
                    size += len(part)
                    if size > limit:
                        try:
                            f.close()
                        except Exception:
                            pass
                        try:
                            dest.unlink(missing_ok=True)
                        except Exception:
                            pass
                        return False
                    f.write(part)
    except Exception:
        try:
            dest.unlink(missing_ok=True)
        except Exception:
            pass
        return False
    return True

async def save_description_file(folder: Path, video: Dict[str, Any]) -> Path:
    desc_text = (video.get("desc") or "").strip()
    url_text = video.get("url") or ""
    content = f"{desc_text}\n\nSource: {url_text}\n"
    path = folder / f"{video['id']}.txt"
    path.write_text(content, encoding="utf-8")
    return path

async def notify_new_video(bot: Bot, chat_ids: List[int], video: Dict[str, Any]) -> None:
    username = video["username"]
    caption = (
        f"{hbold('Новый ролик в TikTok')} у @{username}\n\n"
        f"{(video.get('desc') or '').strip()}\n"
        f"{hlink('Открыть в TikTok', video['url'])}"
    )

    video_file_path: Optional[Path] = None
    # Download video if possible
    play_url = video.get("play_url")
    if play_url:
        # decide storage path
        if SAVE_VIDEOS:
            target_dir = SAVE_DIR / "tiktok" / username
            target_dir.mkdir(parents=True, exist_ok=True)
            video_file_path = target_dir / f"{video['id']}.mp4"
        else:
            # temp file
            video_file_path = Path(tempfile.NamedTemporaryFile(suffix=".mp4", delete=False).name)
        # download
        async with aiohttp.ClientSession() as s:
            ok = await download_with_limit(s, play_url, video_file_path, MAX_VIDEO_MB)
        if not ok:
            log.warning("Video download failed or exceeded limit for %s", play_url)
            # cleanup temp
            if not SAVE_VIDEOS and video_file_path:
                try:
                    video_file_path.unlink(missing_ok=True)
                except Exception:
                    pass
            video_file_path = None
        else:
            # save description alongside if saving permanently
            if SAVE_VIDEOS:
                await save_description_file(video_file_path.parent, video)

    # Send to chats
    for cid in chat_ids:
        sent = False
        if video_file_path and video_file_path.exists():
            try:
                await bot.send_video(
                    cid,
                    video=FSInputFile(str(video_file_path)),
                    caption=caption,
                    supports_streaming=True,
                    disable_notification=True
                )
                sent = True
            except Exception as e:
                log.warning("send_video failed to %s: %s", cid, e)

        if not sent:
            # fallback to link + cover photo (optional)
            cover = video.get("cover")
            if cover:
                try:
                    async with aiohttp.ClientSession() as s:
                        async with s.get(cover) as r:
                            if r.status == 200:
                                data = await r.read()
                                with tempfile.NamedTemporaryFile(suffix=".jpg", delete=False) as tmp:
                                    tmp.write(data)
                                    temp_path = tmp.name
                                try:
                                    await bot.send_photo(cid, photo=FSInputFile(temp_path), caption=caption, disable_notification=True)
                                finally:
                                    try:
                                        os.remove(temp_path)
                                    except Exception:
                                        pass
                                continue
                except Exception as e:
                    log.warning("cover send error: %s", e)
            # last fallback: text only
            try:
                await bot.send_message(cid, caption, disable_web_page_preview=False)
            except Exception as e:
                log.warning("send_message failed to %s: %s", cid, e)

    # cleanup temp file if not saving permanently
    if not SAVE_VIDEOS and video_file_path:
        try:
            video_file_path.unlink(missing_ok=True)
        except Exception:
            pass

async def subscribers_for(username: str) -> List[int]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT chat_id FROM subscriptions WHERE username = ?", (username,))
        rows = await cur.fetchall()
        return [int(r[0]) for r in rows]

async def poller(bot: Bot):
    await init_db()
    log.info("Poller started with interval=%ss", POLL_INTERVAL_SECONDS)
    while True:
        try:
            usernames = await list_all_usernames()
            if not usernames:
                await asyncio.sleep(POLL_INTERVAL_SECONDS)
                continue

            async with aiohttp.ClientSession() as session:
                for username in usernames:
                    try:
                        latest = await fetch_latest_video(session, username)
                        if not latest:
                            continue
                        last_id, _ = await get_last_seen(username)
                        if last_id != latest["id"]:
                            # new video detected
                            await set_last_seen(username, latest["id"], latest.get("create_time"))
                            chats = await subscribers_for(username)
                            if chats:
                                await notify_new_video(bot, chats, latest)
                    except Exception as e:
                        log.exception("poll error for %s: %s", username, e)
                    finally:
                        # polite delay to avoid rate limits
                        await asyncio.sleep(1.2)
        except Exception as e:
            log.exception("Poller loop error: %s", e)
        await asyncio.sleep(POLL_INTERVAL_SECONDS)

# =============================
# Telegram handlers
# =============================
dp = Dispatcher()

@dp.message(Command("start"))
async def cmd_start(message: Message):
    await init_db()
    text = (
        "Привет! Я буду отслеживать новые видео в TikTok по указанным аккаунтам и присылать их прямо сюда.\n\n"
        f"Команды:\n"
        f"/watch @username — подписаться на уведомления по аккаунту\n"
        f"/unwatch @username — отписаться\n"
        f"/list — список ваших подписок\n"
        f"/check — вручную проверить сейчас\n"
        f"/help — помощь и подсказки\n\n"
        f"Интервал проверки: {POLL_INTERVAL_SECONDS}с. Сохранение видео: {'включено' if SAVE_VIDEOS else 'выключено'} → {SAVE_DIR if SAVE_VIDEOS else 'временные файлы'}."
    )
    await message.answer(text)

@dp.message(Command("help"))
async def cmd_help(message: Message):
    help_text = (
        "Как пользоваться:\n\n"
        "1) /watch @username — бот начнет следить за новым видео у этого пользователя TikTok.\n"
        "2) /list — посмотреть, за кем вы уже следите.\n"
        "3) /unwatch @username — отписаться.\n"
        "4) /check — форс-проверка прямо сейчас.\n\n"
        "Бот попытается скачать видео (до лимита MAX_VIDEO_MB) и прислать его сюда с подписью. "
        "Также можно включить сохранение файлов на диск через переменные окружения SAVE_VIDEOS=1 и SAVE_DIR=...\n\n"
        "Важно: используется неофициальный источник данных (tikwm.com). Он может менять формат/ограничивать частоту запросов."
    )
    await message.answer(help_text)

@dp.message(Command("watch"))
async def cmd_watch(message: Message, command: CommandObject):
    if not command.args:
        await message.answer("Укажите имя: /watch @username")
        return
    username = normalize_username(command.args)
    if not username:
        await message.answer("Некорректное имя пользователя.")
        return
    await add_subscription(message.chat.id, username)
    await message.answer(f"Готово! Теперь слежу за @{username}. При появлении нового видео пришлю файл + описание.")

@dp.message(Command("unwatch"))
async def cmd_unwatch(message: Message, command: CommandObject):
    if not command.args:
        await message.answer("Укажите имя: /unwatch @username")
        return
    username = normalize_username(command.args)
    removed = await remove_subscription(message.chat.id, username)
    if removed:
        await message.answer(f"Больше не слежу за @{username} для этого чата.")
    else:
        await message.answer(f"Вы и так не были подписаны на @{username}.")

@dp.message(Command("list"))
async def cmd_list(message: Message):
    subs = await list_subscriptions(message.chat.id)
    if not subs:
        await message.answer("Вы ни на кого не подписаны. Добавьте: /watch @username")
    else:
        await message.answer("Ваши подписки:\n" + "\n".join([f"• @{u}" for u in subs]))

@dp.message(Command("check"))
async def cmd_check(message: Message):
    usernames = await list_subscriptions(message.chat.id)
    if not usernames:
        await message.answer("Сначала оформите подписку: /watch @username")
        return
    await message.answer("Проверяю...")
    async with aiohttp.ClientSession() as session:
        for username in usernames:
            latest = await fetch_latest_video(session, username)
            if latest:
                last_id, _ = await get_last_seen(username)
                status = "новое!" if last_id != latest["id"] else "без изменений"
                await message.answer(f"@{username}: {status}\n{latest['url']}")
                if last_id != latest["id"]:
                    await set_last_seen(username, latest["id"], latest.get("create_time"))
                    # отправим файл и описание прямо сейчас
                    chats = [message.chat.id]
                    await notify_new_video(dp.bot, chats, latest)
            else:
                await message.answer(f"@{username}: не удалось получить данные. Возможно, временные ограничения.")

async def main():
    if not BOT_TOKEN:
        raise RuntimeError("Не задан BOT_TOKEN в переменных окружения или .env")
    await init_db()
    bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode="HTML"))
    # background polling task
    asyncio.create_task(poller(bot))
    # start telegram polling
    await dp.start_polling(bot)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        log.info("Bot stopped.")
