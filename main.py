import asyncio
import hashlib
import hmac
import json
import logging
import os
import platform
import re
import secrets
import shutil
import sqlite3
import stat
import sys
import tarfile
import tempfile
import time
import urllib.request
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from functools import wraps
from html import escape
from pathlib import Path

import aiosqlite
import bcrypt
from aiogram import Bot, F, Router, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.types import InlineKeyboardButton, FSInputFile, InlineKeyboardMarkup, CallbackQuery, ForceReply, Message
from aiohttp import web
from dotenv import load_dotenv

load_dotenv()

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_TG_IDS", "").replace(" ", "").split(",") if x}
HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "8080"))
TUNNEL = os.getenv("TUNNEL", "true").lower() == "true"
COOKIE_SECURE = os.getenv("COOKIE_SECURE", "false").lower() == "true"
DB_PATH = os.getenv("DB_PATH", "shop.db")
PAYMENT_SECRET = os.getenv("PAYMENT_WEBHOOK_SECRET", "")
UPLOAD_DIR = os.getenv("UPLOAD_DIR", "uploads")
REF_PERCENT = int(os.getenv("REFERRAL_PERCENT", "30"))

E = dict(
    box="5884479287171485878", money="5904462880941545555", wallet="5769126056262898415",
    ok="5870633910337015697", no="5870657884844462243", user="5870994129244131212",
    people="5870772616305839506", tag="5886285355279193209", refresh="5345906554510012647",
    horn="6039422865189638057", file="5870528606328852614", info="6028435952299413210",
    gift="6032644646587338669", cal="5890937706803894250", write="5870753782874246579",
    bot="6030400221232501136",
)

def em(key: str, fallback: str) -> str:
    return f'<tg-emoji emoji-id="{E[key]}">{fallback}</tg-emoji>'

esc = lambda s: escape(str(s if s is not None else ""))
rub = lambda kop: f"{kop / 100:,.2f}".replace(",", " ").rstrip("0").rstrip(".") + " ₽"

def ib(text: str, icon: str, data: str) -> InlineKeyboardButton:
    return InlineKeyboardButton(text=text, callback_data=data, icon_custom_emoji_id=E[icon])

db_conn: aiosqlite.Connection
db_lock = asyncio.Lock()

SCHEMA = """
CREATE TABLE IF NOT EXISTS users(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  username TEXT UNIQUE NOT NULL, password_hash TEXT NOT NULL,
  role TEXT NOT NULL DEFAULT 'USER', theme TEXT NOT NULL DEFAULT 'system',
  balance INTEGER NOT NULL DEFAULT 0 CHECK(balance >= 0),
  ref_code TEXT UNIQUE NOT NULL, referred_by INTEGER REFERENCES users(id),
  created_at TEXT NOT NULL DEFAULT (datetime('now')));
CREATE TABLE IF NOT EXISTS sessions(
  token_hash TEXT PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  expires_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS games(
  id INTEGER PRIMARY KEY AUTOINCREMENT, slug TEXT UNIQUE NOT NULL, name TEXT NOT NULL,
  cover_url TEXT, sort INTEGER NOT NULL DEFAULT 0, active INTEGER NOT NULL DEFAULT 1);
CREATE TABLE IF NOT EXISTS products(
  id INTEGER PRIMARY KEY AUTOINCREMENT, game_id INTEGER NOT NULL REFERENCES games(id),
  name TEXT NOT NULL, description TEXT NOT NULL DEFAULT '', image_url TEXT,
  price INTEGER NOT NULL CHECK(price > 0), in_stock INTEGER NOT NULL DEFAULT 1,
  active INTEGER NOT NULL DEFAULT 1, required_fields TEXT NOT NULL DEFAULT '[]');
CREATE TABLE IF NOT EXISTS orders(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER NOT NULL REFERENCES users(id), product_id INTEGER NOT NULL REFERENCES products(id),
  amount INTEGER NOT NULL, pay_method TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'PENDING',
  fields TEXT NOT NULL DEFAULT '{}', created_at TEXT NOT NULL DEFAULT (datetime('now')), paid_at TEXT);
CREATE TABLE IF NOT EXISTS payments(
  id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL REFERENCES users(id),
  amount INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'PENDING',
  provider_id TEXT UNIQUE, created_at TEXT NOT NULL DEFAULT (datetime('now')), paid_at TEXT);
CREATE TABLE IF NOT EXISTS balance_tx(
  id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL REFERENCES users(id),
  delta INTEGER NOT NULL, reason TEXT NOT NULL, ref_id INTEGER, note TEXT,
  created_at TEXT NOT NULL DEFAULT (datetime('now')));
CREATE TABLE IF NOT EXISTS referral_rewards(
  id INTEGER PRIMARY KEY AUTOINCREMENT, order_id INTEGER UNIQUE NOT NULL REFERENCES orders(id),
  referrer_id INTEGER NOT NULL REFERENCES users(id), amount INTEGER NOT NULL,
  created_at TEXT NOT NULL DEFAULT (datetime('now')));
CREATE TABLE IF NOT EXISTS reviews(
  id INTEGER PRIMARY KEY AUTOINCREMENT, order_id INTEGER UNIQUE NOT NULL REFERENCES orders(id),
  user_id INTEGER NOT NULL REFERENCES users(id), product_id INTEGER NOT NULL REFERENCES products(id),
  rating INTEGER NOT NULL CHECK(rating BETWEEN 1 AND 5), text TEXT NOT NULL,
  approved INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL DEFAULT (datetime('now')));
CREATE TABLE IF NOT EXISTS tickets(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER NOT NULL REFERENCES users(id), category TEXT NOT NULL, order_num INTEGER,
  status TEXT NOT NULL DEFAULT 'NEW', created_at TEXT NOT NULL DEFAULT (datetime('now')));
CREATE TABLE IF NOT EXISTS ticket_messages(
  id INTEGER PRIMARY KEY AUTOINCREMENT, ticket_id INTEGER NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
  author TEXT NOT NULL, text TEXT NOT NULL, attachments TEXT NOT NULL DEFAULT '[]',
  created_at TEXT NOT NULL DEFAULT (datetime('now')));
CREATE TABLE IF NOT EXISTS uploads(
  name TEXT PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id),
  attached INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL DEFAULT (datetime('now')));
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS audit(
  id INTEGER PRIMARY KEY AUTOINCREMENT, actor TEXT NOT NULL, action TEXT NOT NULL,
  details TEXT NOT NULL DEFAULT '{}', created_at TEXT NOT NULL DEFAULT (datetime('now')));
"""

GAMES = ["Steam", "Genshin Impact", "Brawl Stars", "Clash Royale", "Free Fire", "PUBG Mobile", "Telegram", "Standoff 2", "Roblox"]

async def db_init():
    global db_conn
    db_conn = await aiosqlite.connect(DB_PATH)
    db_conn.row_factory = aiosqlite.Row
    await db_conn.execute("PRAGMA foreign_keys=ON")
    await db_conn.execute("PRAGMA journal_mode=WAL")
    await db_conn.executescript(SCHEMA)
    for i, name in enumerate(GAMES):
        await db_conn.execute("INSERT INTO games(slug,name,sort) VALUES(?,?,?) ON CONFLICT(slug) DO UPDATE SET sort=excluded.sort",
                           (name.lower().replace(" ", "-"), name, i))
    try:
        await db_conn.execute("ALTER TABLE users ADD COLUMN avatar TEXT")
    except Exception:
        pass
    try:
        await db_conn.execute("ALTER TABLE products ADD COLUMN category TEXT NOT NULL DEFAULT ''")
    except Exception:
        pass
    await db_conn.commit()

async def db_one(sql, args=()):
    return await (await db_conn.execute(sql, args)).fetchone()

async def db_all(sql, args=()):
    return await (await db_conn.execute(sql, args)).fetchall()

@asynccontextmanager
async def db_tx():
    async with db_lock:
        try:
            yield db_conn
            await db_conn.commit()
        except BaseException:
            await db_conn.rollback()
            raise

log = logging.getLogger("notify")
bot: Bot | None = None

STATUS_RU = {"PENDING": "Ожидает оплаты", "PAID": "Оплачено", "PROCESSING": "В обработке",
             "COMPLETED": "Выполнен", "CANCELLED": "Отменён", "REFUNDED": "Возврат"}
METHOD_RU = {"BALANCE": "Баланс", "CARD": "Карта", "SBP": "СБП", "CRYPTO": "Крипто"}

async def notify_admins(text: str, kb: InlineKeyboardMarkup | None = None):
    if not bot:
        log.warning("Бот не запущен, уведомление пропущено")
        return
    for aid in ADMIN_IDS:
        try:
            await bot.send_message(aid, text, reply_markup=kb, disable_web_page_preview=True)
        except Exception as e:
            log.error("send to %s failed: %s", aid, e)

async def notify_order_card(order_id: int):
    o = await db_one("""SELECT o.*, u.username, u.id uid, p.name pname, g.name gname FROM orders o
        JOIN users u ON u.id=o.user_id JOIN products p ON p.id=o.product_id JOIN games g ON g.id=p.game_id
        WHERE o.id=?""", (order_id,))
    fields = json.loads(o["fields"])
    text = (f"<b>{em('box','📦')} НОВЫЙ ЗАКАЗ!</b>\n\n"
            f"{em('tag','🏷')} Номер заказа: <b>#{o['id']}</b>\n"
            f"{em('user','👤')} Покупатель: {esc(o['username'])}\n"
            f"{em('tag','🏷')} ID пользователя: <code>{o['uid']}</code>\n"
            f"{em('bot','🤖')} Игра: {esc(o['gname'])}\n"
            f"{em('box','📦')} Товар: {esc(o['pname'])}\n"
            f"{em('money','🪙')} Сумма: <b>{rub(o['amount'])}</b>\n"
            f"{em('wallet','👛')} Способ оплаты: {METHOD_RU[o['pay_method']]}\n"
            f"{em('cal','📅')} Дата: {esc(o['created_at'])} UTC\n"
            + (f"{em('file','📁')} Данные: <code>{esc(json.dumps(fields, ensure_ascii=False))}</code>\n" if fields else "")
            + f"\n{em('info','ℹ')} Статус: <b>{STATUS_RU[o['status']]}</b>")
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [ib("Подтвердить заказ", "ok", f"o:ok:{o['id']}"), ib("Отменить заказ", "no", f"o:no:{o['id']}")],
        [ib("Изменить статус", "refresh", f"o:st:{o['id']}"), ib("Информация о покупателе", "user", f"u:{o['uid']}")],
    ])
    return text, kb

async def notify_new_order(order_id: int):
    text, kb = await notify_order_card(order_id)
    await notify_admins(text, kb)

async def notify_paid(order_id: int):
    o = await db_one("""SELECT o.id, o.amount, u.username, p.name pname FROM orders o
        JOIN users u ON u.id=o.user_id JOIN products p ON p.id=o.product_id WHERE o.id=?""", (order_id,))
    await notify_admins(f"<b>{em('money','🪙')} ОПЛАТА ПОЛУЧЕНА!</b>\n\n"
                 f"{em('tag','🏷')} Номер заказа: <b>#{o['id']}</b>\n{em('user','👤')} Пользователь: {esc(o['username'])}\n"
                 f"{em('money','🪙')} Сумма: <b>{rub(o['amount'])}</b>\n{em('box','📦')} Товар: {esc(o['pname'])}\n"
                 f"{em('ok','✅')} Статус: <b>Оплачено</b>")

async def notify_topup(user_id: int, amount: int):
    u = await db_one("SELECT username FROM users WHERE id=?", (user_id,))
    await notify_admins(f"<b>{em('wallet','👛')} ПОПОЛНЕНИЕ БАЛАНСА</b>\n\n{em('user','👤')} {esc(u['username'])} (ID {user_id})\n"
                 f"{em('money','🪙')} Сумма: <b>{rub(amount)}</b>")

async def notify_registration(user_id: int, username: str):
    await notify_admins(f"<b>{em('people','👥')} НОВАЯ РЕГИСТРАЦИЯ</b>\n\n{em('user','👤')} {esc(username)}\n"
                 f"{em('tag','🏷')} ID: <code>{user_id}</code>")

async def notify_referral(referrer_id: int, order_id: int, amount: int):
    u = await db_one("SELECT username FROM users WHERE id=?", (referrer_id,))
    await notify_admins(f"<b>{em('gift','🎁')} РЕФЕРАЛЬНОЕ НАЧИСЛЕНИЕ</b>\n\n{em('user','👤')} {esc(u['username'])}\n"
                 f"{em('tag','🏷')} За заказ #{order_id}\n{em('money','🪙')} {rub(amount)}")

async def notify_payment_error(user_id: int, reason: str):
    await notify_admins(f"<b>{em('no','❌')} ОШИБКА ПЛАТЕЖА</b>\n\n{em('user','👤')} user: <code>{user_id}</code>\n"
                 f"{em('info','ℹ')} {esc(reason)}")

async def notify_ticket(ticket_id: int):
    t = await db_one("""SELECT t.*, u.username FROM tickets t JOIN users u ON u.id=t.user_id WHERE t.id=?""", (ticket_id,))
    m = await db_one("SELECT * FROM ticket_messages WHERE ticket_id=? ORDER BY id LIMIT 1", (ticket_id,))
    files = len(json.loads(m["attachments"]))
    rows = [[ib("Ответить", "write", f"t:re:{t['id']}"), ib("Закрыть обращение", "ok", f"t:cl:{t['id']}")],
            [ib("Профиль пользователя", "user", f"u:{t['user_id']}")]]
    if t["order_num"]:
        rows[1].append(ib("Информация о заказе", "box", f"t:o:{t['id']}"))
    await notify_admins(
        f"<b>{em('horn','📣')} НОВОЕ ОБРАЩЕНИЕ В ПОДДЕРЖКУ!</b> #T{t['id']}\n\n"
        f"{em('user','👤')} Пользователь: {esc(t['username'])}\n{em('tag','🏷')} ID: <code>{t['user_id']}</code>\n"
        f"{em('box','📦')} Номер заказа: {('#' + str(t['order_num'])) if t['order_num'] else '—'}\n"
        f"{em('info','ℹ')} Категория: {esc(t['category'])}\n\n{em('write','✍')} Сообщение:\n{esc(m['text'])}\n\n"
        f"{em('file','📁')} Прикреплённые файлы: {files}",
        InlineKeyboardMarkup(inline_keyboard=rows))
    if bot:
        for name in json.loads(m["attachments"]):
            for aid in ADMIN_IDS:
                try:
                    await bot.send_photo(aid, FSInputFile(Path(UPLOAD_DIR) / name), caption=f"Файл к обращению #T{t['id']}", parse_mode=None)
                except Exception as e:
                    log.error("photo to %s failed: %s", aid, e)

async def notify_review(review_id: int):
    r = await db_one("""SELECT r.*, u.username, p.name pname FROM reviews r JOIN users u ON u.id=r.user_id
        JOIN products p ON p.id=r.product_id WHERE r.id=?""", (review_id,))
    await notify_admins(f"<b>{em('write','✍')} НОВЫЙ ОТЗЫВ</b> (ждёт модерации)\n\n{em('user','👤')} {esc(r['username'])}\n"
                 f"{em('box','📦')} Товар: {esc(r['pname'])}\n{em('info','ℹ')} Оценка: {r['rating']}/5\n\n{esc(r['text'])}",
                 InlineKeyboardMarkup(inline_keyboard=[[ib("Одобрить", "ok", f"r:ok:{r['id']}"), ib("Удалить", "no", f"r:del:{r['id']}")]]))

FINAL = {"CANCELLED", "REFUNDED"}
REWARDED = {"PAID", "PROCESSING", "COMPLETED"}
ALL_STATUSES = {"PENDING", "PAID", "PROCESSING", "COMPLETED", "CANCELLED", "REFUNDED"}

async def _grant_referral(c, order_id: int, user_id: int, amount: int):
    u = await (await c.execute("SELECT referred_by FROM users WHERE id=?", (user_id,))).fetchone()
    if not u or not u["referred_by"]:
        return None
    reward = amount * REF_PERCENT // 100
    if reward <= 0:
        return None
    cur = await c.execute("INSERT OR IGNORE INTO referral_rewards(order_id,referrer_id,amount) VALUES(?,?,?)",
                          (order_id, u["referred_by"], reward))
    if cur.rowcount == 0:
        return None
    await c.execute("UPDATE users SET balance=balance+? WHERE id=?", (reward, u["referred_by"]))
    await c.execute("INSERT INTO balance_tx(user_id,delta,reason,ref_id) VALUES(?,?,'REFERRAL',?)",
                    (u["referred_by"], reward, order_id))
    return (u["referred_by"], reward)

async def set_order_status(order_id: int, new: str, actor: str) -> bool:
    if new not in ALL_STATUSES:
        raise ValueError("Неизвестный статус")
    became_paid, reward = False, None
    async with db_tx() as c:
        o = await (await c.execute("SELECT * FROM orders WHERE id=?", (order_id,))).fetchone()
        if not o:
            raise ValueError("Заказ не найден")
        if o["status"] == new:
            return False
        if o["status"] in FINAL:
            raise ValueError("Заказ уже закрыт и не может быть изменён")
        was_paid = o["status"] != "PENDING"
        if new in FINAL and was_paid and o["pay_method"] == "BALANCE":
            await c.execute("UPDATE users SET balance=balance+? WHERE id=?", (o["amount"], o["user_id"]))
            await c.execute("INSERT INTO balance_tx(user_id,delta,reason,ref_id) VALUES(?,?,'REFUND',?)",
                            (o["user_id"], o["amount"], order_id))
        became_paid = o["status"] == "PENDING" and new in REWARDED
        await c.execute("UPDATE orders SET status=?, paid_at=CASE WHEN ? THEN datetime('now') ELSE paid_at END WHERE id=?",
                        (new, became_paid, order_id))
        if new in REWARDED:
            reward = await _grant_referral(c, order_id, o["user_id"], o["amount"])
        if new in FINAL:
            rw = await (await c.execute("SELECT referrer_id, amount FROM referral_rewards WHERE order_id=?", (order_id,))).fetchone()
            if rw:
                ref = await (await c.execute("SELECT balance FROM users WHERE id=?", (rw["referrer_id"],))).fetchone()
                take = min(ref["balance"], rw["amount"])
                if take:
                    await c.execute("UPDATE users SET balance=balance-? WHERE id=?", (take, rw["referrer_id"]))
                    await c.execute("INSERT INTO balance_tx(user_id,delta,reason,ref_id,note) VALUES(?,?,'REFERRAL_REVERT',?,?)",
                                    (rw["referrer_id"], -take, order_id, "Возврат/отмена заказа"))
                await c.execute("DELETE FROM referral_rewards WHERE order_id=?", (order_id,))
        await c.execute("INSERT INTO audit(actor,action,details) VALUES(?,?,?)",
                        (actor, "order.status", json.dumps({"order": order_id, "from": o["status"], "to": new})))
    if became_paid:
        await notify_paid(order_id)
    if reward:
        await notify_referral(reward[0], order_id, reward[1])
    return True

async def create_order(user: dict, product_id: int, pay_method: str, fields: dict):
    p = await db_one("SELECT * FROM products WHERE id=?", (product_id,))
    if not p or not p["active"] or not p["in_stock"]:
        return None, "Товар недоступен"
    required = json.loads(p["required_fields"])
    clean = {}
    for f in required:
        v = str(fields.get(f, "")).strip()[:200]
        if not v:
            return None, f"Укажите: {f}"
        clean[f] = v
    reward = None
    async with db_tx() as c:
        status, paid_at = "PENDING", None
        if pay_method == "BALANCE":
            cur = await c.execute("UPDATE users SET balance=balance-? WHERE id=? AND balance>=?",
                                  (p["price"], user["id"], p["price"]))
            if cur.rowcount == 0:
                return None, "Недостаточно средств на балансе"
            status = "PAID"
        cur = await c.execute(
            "INSERT INTO orders(user_id,product_id,amount,pay_method,status,fields,paid_at) "
            "VALUES(?,?,?,?,?,?,CASE WHEN ?='PAID' THEN datetime('now') END)",
            (user["id"], p["id"], p["price"], pay_method, status, json.dumps(clean, ensure_ascii=False), status))
        oid = cur.lastrowid
        if status == "PAID":
            await c.execute("INSERT INTO balance_tx(user_id,delta,reason,ref_id) VALUES(?,?,'ORDER',?)",
                            (user["id"], -p["price"], oid))
            reward = await _grant_referral(c, oid, user["id"], p["price"])
        await c.execute("INSERT INTO audit(actor,action,details) VALUES(?,?,?)",
                        (f"user:{user['id']}", "order.create", json.dumps({"order": oid})))
    await notify_new_order(oid)
    if status == "PAID":
        await notify_paid(oid)
    if reward:
        await notify_referral(reward[0], oid, reward[1])
    return oid, None

COOKIE = "d4_session"
TTL = 60 * 60 * 24 * 30
STATIC = Path(__file__).parent / "static"
_hits: dict[str, tuple[int, float]] = {}

def limited(key: str, mx: int, window: int) -> bool:
    now = time.time()
    n, reset = _hits.get(key, (0, now + window))
    if reset < now:
        n, reset = 0, now + window
    _hits[key] = (n + 1, reset)
    return n + 1 > mx

def err(msg: str, status=400):
    return web.json_response({"error": msg}, status=status)

async def body(request) -> dict:
    try:
        d = await request.json()
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}

async def current_user(request):
    t = request.cookies.get(COOKIE)
    if not t:
        return None
    return await db_one("""SELECT u.* FROM sessions s JOIN users u ON u.id=s.user_id
        WHERE s.token_hash=? AND s.expires_at > datetime('now')""", (hashlib.sha256(t.encode()).hexdigest(),))

async def open_session(resp, user_id: int):
    token = secrets.token_urlsafe(32)
    exp = (datetime.utcnow() + timedelta(seconds=TTL)).strftime("%Y-%m-%d %H:%M:%S")
    async with db_tx() as c:
        await c.execute("INSERT INTO sessions VALUES(?,?,?)", (hashlib.sha256(token.encode()).hexdigest(), user_id, exp))
    resp.set_cookie(COOKIE, token, max_age=TTL, httponly=True, samesite="Lax", secure=COOKIE_SECURE, path="/")

def public_user(u):
    return {"avatar": u["avatar"], "id": u["id"], "username": u["username"], "balance": u["balance"], "theme": u["theme"],
            "role": u["role"], "ref_code": u["ref_code"]}

@web.middleware
async def csrf_guard(request, handler):
    if request.method == "POST" and request.path != "/api/payments/webhook":
        if request.path == "/api/upload":
            if request.headers.get("X-Requested-With") != "dan4ik":
                return err("Запрещено", 403)
        elif not request.content_type.startswith("application/json"):
            return err("Ожидается JSON", 415)
    return await handler(request)

async def register(request):
    if limited(f"reg:{request.remote}", 5, 600):
        return err("Слишком много попыток, попробуйте позже", 429)
    d = await body(request)
    username, password = str(d.get("username", "")).strip(), str(d.get("password", ""))
    if not re.fullmatch(r"[A-Za-z0-9_]{3,24}", username):
        return err("Имя: 3–24 символа, латиница, цифры и _")
    if not 8 <= len(password) <= 100:
        return err("Пароль: от 8 до 100 символов")
    if await db_one("SELECT 1 FROM users WHERE username=?", (username,)):
        return err("Имя уже занято", 409)
    ref = await db_one("SELECT id FROM users WHERE ref_code=?", (str(d.get("ref", "")),)) if d.get("ref") else None
    ph = (await asyncio.to_thread(bcrypt.hashpw, password.encode(), bcrypt.gensalt(12))).decode()
    async with db_tx() as c:
        cur = await c.execute("INSERT INTO users(username,password_hash,ref_code,referred_by) VALUES(?,?,?,?)",
                              (username, ph, secrets.token_urlsafe(6), ref["id"] if ref else None))
        uid = cur.lastrowid
    resp = web.json_response({"ok": True})
    await open_session(resp, uid)
    asyncio.create_task(notify_registration(uid, username))
    return resp

async def login(request):
    if limited(f"login:{request.remote}", 10, 600):
        return err("Слишком много попыток, попробуйте позже", 429)
    d = await body(request)
    u = await db_one("SELECT * FROM users WHERE username=?", (str(d.get("username", "")),))
    ok = u and await asyncio.to_thread(bcrypt.checkpw, str(d.get("password", "")).encode(), u["password_hash"].encode())
    if not ok:
        return err("Неверный логин или пароль", 401)
    resp = web.json_response({"ok": True})
    await open_session(resp, u["id"])
    return resp

async def logout(request):
    t = request.cookies.get(COOKIE)
    if t:
        async with db_tx() as c:
            await c.execute("DELETE FROM sessions WHERE token_hash=?", (hashlib.sha256(t.encode()).hexdigest(),))
    resp = web.json_response({"ok": True})
    resp.del_cookie(COOKIE, path="/")
    return resp

async def me(request):
    u = await current_user(request)
    return web.json_response({"user": public_user(u) if u else None})

async def set_theme(request):
    u = await current_user(request)
    if not u:
        return err("Нужно войти", 401)
    theme = (await body(request)).get("theme")
    if theme not in ("system", "light", "dark"):
        return err("Неверная тема")
    async with db_tx() as c:
        await c.execute("UPDATE users SET theme=? WHERE id=?", (theme, u["id"]))
    return web.json_response({"ok": True})

async def games(request):
    rows = await db_all("SELECT slug,name,cover_url FROM games WHERE active=1 ORDER BY sort")
    return web.json_response([dict(r) for r in rows])

async def game(request):
    g = await db_one("SELECT * FROM games WHERE slug=? AND active=1", (request.match_info["slug"],))
    if not g:
        return err("Игра не найдена", 404)
    ps = await db_all("SELECT id,name,description,image_url,price,in_stock,required_fields,category FROM products "
                       "WHERE game_id=? AND active=1 ORDER BY price", (g["id"],))
    return web.json_response({"name": g["name"], "cover_url": g["cover_url"], "products": [
        {**dict(p), "required_fields": json.loads(p["required_fields"])} for p in ps]})

async def orders_create(request):
    u = await current_user(request)
    if not u:
        return err("Нужно войти", 401)
    if limited(f"order:{u['id']}", 10, 60):
        return err("Слишком часто", 429)
    d = await body(request)
    method = d.get("pay_method")
    if method not in ("BALANCE", "CARD", "SBP", "CRYPTO"):
        return err("Выберите способ оплаты")
    try:
        pid = int(d.get("product_id"))
    except (TypeError, ValueError):
        return err("Неверный товар")
    oid, e = await create_order(dict(u), pid, method, d.get("fields") if isinstance(d.get("fields"), dict) else {})
    return err(e, 402 if "средств" in e else 400) if e else web.json_response({"ok": True, "number": oid})

async def profile(request):
    u = await current_user(request)
    if not u:
        return err("Нужно войти", 401)
    orders = await db_all("""SELECT o.id,o.amount,o.status,o.created_at,p.name FROM orders o
        JOIN products p ON p.id=o.product_id WHERE o.user_id=? ORDER BY o.id DESC LIMIT 50""", (u["id"],))
    topups = await db_all("SELECT amount,status,created_at FROM payments WHERE user_id=? ORDER BY id DESC LIMIT 50", (u["id"],))
    refs = await db_one("""SELECT (SELECT COUNT(*) FROM users WHERE referred_by=?) cnt,
        COALESCE((SELECT SUM(amount) FROM referral_rewards WHERE referrer_id=?),0) earned""", (u["id"], u["id"]))
    rewards = await db_all("SELECT order_id,amount,created_at FROM referral_rewards WHERE referrer_id=? ORDER BY id DESC LIMIT 50", (u["id"],))
    tickets = await db_all("SELECT id,category,status,created_at FROM tickets WHERE user_id=? ORDER BY id DESC LIMIT 20", (u["id"],))
    reviewable = await db_all("""SELECT o.id, p.name FROM orders o JOIN products p ON p.id=o.product_id
        WHERE o.user_id=? AND o.status='COMPLETED' AND NOT EXISTS(SELECT 1 FROM reviews r WHERE r.order_id=o.id)""", (u["id"],))
    st = await db_one("""SELECT COUNT(*) total,
        COALESCE(SUM(status='COMPLETED'),0) completed,
        COALESCE(SUM(CASE WHEN status IN ('PAID','PROCESSING','COMPLETED') THEN amount END),0) spent,
        MAX(CASE WHEN status IN ('PAID','PROCESSING','COMPLETED') THEN COALESCE(paid_at,created_at) END) last_purchase
        FROM orders WHERE user_id=?""", (u["id"],))
    return web.json_response({
        "user": {**public_user(u), "created_at": u["created_at"]},
        "stats": {"total": st["total"], "completed": st["completed"], "spent": st["spent"], "last_purchase": st["last_purchase"]},
        "orders": [dict(r) for r in orders], "topups": [dict(r) for r in topups],
        "referrals": {"count": refs["cnt"], "earned": refs["earned"], "history": [dict(r) for r in rewards]},
        "tickets": [dict(r) for r in tickets], "reviewable": [dict(r) for r in reviewable]})

async def topup(request):
    u = await current_user(request)
    if not u:
        return err("Нужно войти", 401)
    if not PAYMENT_SECRET:
        return err("Платёжная система не подключена. Пополнение временно недоступно.", 503)
    return err("Провайдер оплаты не настроен", 501)

async def payments_webhook(request):
    if not PAYMENT_SECRET:
        return err("Платёжная система не подключена", 503)
    raw = await request.read()
    sig = request.headers.get("X-Signature", "")
    good = hmac.new(PAYMENT_SECRET.encode(), raw, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sig, good):
        return err("bad signature", 401)
    try:
        evt = json.loads(raw)
        pid = int(evt["payment_id"])
    except Exception:
        return err("bad payload")
    p = await db_one("SELECT * FROM payments WHERE id=?", (pid,))
    if not p:
        return err("unknown payment", 404)
    if evt.get("status") != "succeeded":
        async with db_tx() as c:
            await c.execute("UPDATE payments SET status='FAILED' WHERE id=? AND status='PENDING'", (pid,))
        await notify_payment_error(p["user_id"], f"Платёж {pid}: {evt.get('status')}")
        return web.json_response({"ok": True})
    credited = False
    async with db_tx() as c:
        cur = await c.execute("UPDATE payments SET status='SUCCEEDED', provider_id=?, paid_at=datetime('now') "
                              "WHERE id=? AND status='PENDING'", (str(evt.get("provider_id")), pid))
        if cur.rowcount:
            await c.execute("UPDATE users SET balance=balance+? WHERE id=?", (p["amount"], p["user_id"]))
            await c.execute("INSERT INTO balance_tx(user_id,delta,reason,ref_id) VALUES(?,?,'TOPUP',?)",
                            (p["user_id"], p["amount"], pid))
            credited = True
    if credited:
        await notify_topup(p["user_id"], p["amount"])
    return web.json_response({"ok": True})

CATEGORIES = ("Проблема с заказом", "Не пришли средства", "Вопрос по оплате", "Другое")

async def support_create(request):
    u = await current_user(request)
    if not u:
        return err("Нужно войти", 401)
    if limited(f"ticket:{u['id']}", 5, 600):
        return err("Слишком много обращений", 429)
    d = await body(request)
    text, cat = str(d.get("text", "")).strip(), d.get("category")
    if cat not in CATEGORIES:
        return err("Выберите категорию")
    if not 5 <= len(text) <= 3000:
        return err("Сообщение: от 5 до 3000 символов")
    order_num = None
    if d.get("order_num"):
        try:
            order_num = int(d["order_num"])
        except ValueError:
            return err("Неверный номер заказа")
    names = d.get("attachments") if isinstance(d.get("attachments"), list) else []
    if len(names) > 5:
        return err("Не более 5 файлов")
    async with db_tx() as c:
        for n in names:
            cur = await c.execute("UPDATE uploads SET attached=1 WHERE name=? AND user_id=? AND attached=0", (str(n), u["id"]))
            if cur.rowcount == 0:
                return err("Файл не найден, загрузите его заново")
        cur = await c.execute("INSERT INTO tickets(user_id,category,order_num) VALUES(?,?,?)", (u["id"], cat, order_num))
        tid = cur.lastrowid
        await c.execute("INSERT INTO ticket_messages(ticket_id,author,text,attachments) VALUES(?,'USER',?,?)",
                        (tid, text, json.dumps([str(n) for n in names])))
    await notify_ticket(tid)
    return web.json_response({"ok": True, "number": tid})

async def ticket_view(request):
    u = await current_user(request)
    if not u:
        return err("Нужно войти", 401)
    tid = int(request.match_info["id"])
    t = await db_one("SELECT * FROM tickets WHERE id=? AND user_id=?", (tid, u["id"]))
    if not t:
        return err("Не найдено", 404)
    ms = await db_all("SELECT author,text,attachments,created_at FROM ticket_messages WHERE ticket_id=? ORDER BY id", (tid,))
    return web.json_response({"ticket": dict(t), "messages": [{**dict(m), "attachments": json.loads(m["attachments"])} for m in ms]})

async def reviews(request):
    rows = await db_all("""SELECT r.rating,r.text,r.created_at,u.username,p.name pname,p.price FROM reviews r
        JOIN users u ON u.id=r.user_id JOIN products p ON p.id=r.product_id WHERE r.approved=1 ORDER BY r.id DESC LIMIT 100""")
    stat = await db_one("SELECT COUNT(*) n, AVG(rating) avg, SUM(rating>=4) good FROM reviews WHERE approved=1")
    return web.json_response({"count": stat["n"], "avg": round(stat["avg"], 1) if stat["avg"] else None,
                              "happy": stat["good"] or 0, "items": [dict(r) for r in rows]})

def _sniff(b: bytes):
    if b.startswith(b"\x89PNG\r\n\x1a\n"): return "png"
    if b.startswith(b"\xff\xd8\xff"): return "jpg"
    if b[:4] == b"RIFF" and b[8:12] == b"WEBP": return "webp"
    return None

async def upload(request):
    u = await current_user(request)
    if not u:
        return err("Нужно войти", 401)
    if limited(f"upload:{u['id']}", 20, 600):
        return err("Слишком много загрузок", 429)
    if request.content_length and request.content_length > 6 * 1024 * 1024:
        return err("Файл больше 5 МБ", 413)
    field = await (await request.multipart()).next()
    if not field or field.name != "file":
        return err("Файл не передан")
    data = bytearray()
    while chunk := await field.read_chunk(65536):
        data += chunk
        if len(data) > 5 * 1024 * 1024:
            return err("Файл больше 5 МБ", 413)
    ext = _sniff(bytes(data))
    if not ext:
        return err("Допустимы только PNG, JPG и WEBP")
    name = f"{secrets.token_hex(16)}.{ext}"
    Path(UPLOAD_DIR).mkdir(parents=True, exist_ok=True)
    await asyncio.to_thread((Path(UPLOAD_DIR) / name).write_bytes, bytes(data))
    async with db_tx() as c:
        await c.execute("INSERT INTO uploads(name,user_id) VALUES(?,?)", (name, u["id"]))
    return web.json_response({"name": name})

async def file_get(request):
    u = await current_user(request)
    name = request.match_info["name"]
    if not u or not re.fullmatch(r"[a-f0-9]{32}\.(png|jpg|webp)", name):
        return err("Не найдено", 404)
    row = await db_one("SELECT user_id FROM uploads WHERE name=?", (name,))
    if not row or (row["user_id"] != u["id"] and u["role"] != "ADMIN"):
        return err("Не найдено", 404)
    return web.FileResponse(Path(UPLOAD_DIR) / name, headers={"X-Content-Type-Options": "nosniff", "Cache-Control": "private, max-age=3600"})

async def review_create(request):
    u = await current_user(request)
    if not u:
        return err("Нужно войти", 401)
    if limited(f"review:{u['id']}", 5, 600):
        return err("Слишком часто", 429)
    d = await body(request)
    try:
        rating, oid = int(d["rating"]), int(d["order_id"])
    except (KeyError, ValueError, TypeError):
        return err("Выберите заказ и оценку")
    text = str(d.get("text", "")).strip()
    if not 1 <= rating <= 5 or not 3 <= len(text) <= 1000:
        return err("Оценка 1–5 и текст от 3 до 1000 символов")
    o = await db_one("SELECT product_id FROM orders WHERE id=? AND user_id=? AND status='COMPLETED'", (oid, u["id"]))
    if not o:
        return err("Отзыв можно оставить после выполненного заказа")
    try:
        async with db_tx() as c:
            rid = (await c.execute("INSERT INTO reviews(order_id,user_id,product_id,rating,text) VALUES(?,?,?,?,?)",
                                   (oid, u["id"], o["product_id"], rating, text))).lastrowid
    except sqlite3.IntegrityError:
        return err("Отзыв на этот заказ уже оставлен", 409)
    await notify_review(rid)
    return web.json_response({"ok": True})

SETTING_DEFAULTS = {
    "hero_title": "Донат в любимые игры за пару минут",
    "hero_text": "Выберите игру, укажите данные аккаунта и оплатите. Статус заказа виден в профиле, а поддержка отвечает прямо на сайте.",
    "support_hours": "Ответим в рабочее время. Точные часы работы поддержки укажет администратор.",
}

async def get_settings() -> dict:
    rows = await db_all("SELECT key,value FROM settings")
    return {**SETTING_DEFAULTS, **{r["key"]: r["value"] for r in rows if r["key"] in SETTING_DEFAULTS}}

async def settings_get(request):
    return web.json_response(await get_settings())

async def home(request):
    popular = await db_all("""SELECT p.id,p.name,p.price,p.image_url,g.name gname FROM products p
        JOIN games g ON g.id=p.game_id JOIN orders o ON o.product_id=p.id AND o.status IN ('PAID','PROCESSING','COMPLETED')
        WHERE p.active=1 AND p.in_stock=1 GROUP BY p.id ORDER BY COUNT(o.id) DESC LIMIT 6""")
    latest = await db_all("""SELECT r.rating,r.text,r.created_at,u.username,p.name pname FROM reviews r
        JOIN users u ON u.id=r.user_id JOIN products p ON p.id=r.product_id WHERE r.approved=1 ORDER BY r.id DESC LIMIT 3""")
    return web.json_response({"popular": [dict(r) for r in popular], "reviews": [dict(r) for r in latest],
                              "settings": await get_settings()})

async def avatar_set(request):
    u = await current_user(request)
    if not u:
        return err("Нужно войти", 401)
    name = str((await body(request)).get("name", ""))
    if not await db_one("SELECT 1 FROM uploads WHERE name=? AND user_id=?", (name, u["id"])):
        return err("Файл не найден")
    async with db_tx() as c:
        await c.execute("UPDATE users SET avatar=? WHERE id=?", (name, u["id"]))
        await c.execute("UPDATE uploads SET attached=1 WHERE name=?", (name,))
    return web.json_response({"ok": True})

async def index(request):
    return web.FileResponse(STATIC / "index.html")

def make_app() -> web.Application:
    app = web.Application(middlewares=[csrf_guard], client_max_size=1024 * 64)
    app.add_routes([
        web.get("/", index),
        web.post("/api/register", register), web.post("/api/login", login), web.post("/api/logout", logout),
        web.get("/api/me", me), web.post("/api/theme", set_theme),
        web.get("/api/games", games), web.get("/api/games/{slug}", game),
        web.post("/api/orders", orders_create), web.get("/api/profile", profile), web.post("/api/topup", topup),
        web.post("/api/payments/webhook", payments_webhook),
        web.post("/api/support", support_create), web.get("/api/support/{id:\\d+}", ticket_view),
        web.get("/api/settings", settings_get), web.get("/api/home", home), web.post("/api/avatar", avatar_set),
        web.get("/api/reviews", reviews), web.post("/api/reviews", review_create),
        web.post("/api/upload", upload), web.get("/api/file/{name}", file_get),
    ])
    app.add_routes(admin_routes)
    return app

def admin_only(fn):
    @wraps(fn)
    async def wrapper(request):
        u = await current_user(request)
        if not u or u["role"] != "ADMIN":
            return err("Доступ запрещён", 403)
        request["admin"] = u
        return await fn(request)
    return wrapper

async def page(request):
    raise web.HTTPFound("/#/admin")

@admin_only
async def stats(request):
    r = await db_one("""SELECT
      (SELECT COUNT(*) FROM users) users, (SELECT COUNT(*) FROM orders) orders,
      (SELECT COUNT(*) FROM orders WHERE status IN ('PAID','PROCESSING','COMPLETED')) paid,
      COALESCE((SELECT SUM(amount) FROM orders WHERE status IN ('PAID','PROCESSING','COMPLETED')),0) revenue,
      (SELECT COUNT(*) FROM tickets WHERE status='NEW') new_tickets""")
    top = await db_all("""SELECT p.name, COUNT(*) n FROM orders o JOIN products p ON p.id=o.product_id
      WHERE o.status IN ('PAID','PROCESSING','COMPLETED') GROUP BY p.id ORDER BY n DESC LIMIT 5""")
    return web.json_response({**dict(r), "top": [dict(t) for t in top]})

@admin_only
async def orders(request):
    st, q = request.query.get("status", ""), request.query.get("q", "").strip()
    sql = """SELECT o.id,o.amount,o.status,o.pay_method,o.created_at,o.fields,u.username,p.name pname FROM orders o
      JOIN users u ON u.id=o.user_id JOIN products p ON p.id=o.product_id WHERE 1=1"""
    args = []
    if st in ALL_STATUSES:
        sql += " AND o.status=?"; args.append(st)
    if q:
        sql += " AND (u.username LIKE ? OR CAST(o.id AS TEXT)=?)"; args += [f"%{q}%", q.lstrip("#")]
    rows = await db_all(sql + " ORDER BY o.id DESC LIMIT 200", args)
    return web.json_response([dict(r) for r in rows])

@admin_only
async def order_status(request):
    d = await body(request)
    try:
        await set_order_status(int(d.get("id")), d.get("status"), f"web:{request['admin']['id']}")
    except (ValueError, TypeError) as e:
        return err(str(e))
    return web.json_response({"ok": True})

@admin_only
async def admin_games(request):
    return web.json_response([dict(r) for r in await db_all("SELECT id,slug,name,cover_url,active FROM games ORDER BY sort")])

@admin_only
async def game_save(request):
    d = await body(request)
    async with db_tx() as c:
        await c.execute("UPDATE games SET cover_url=?, active=? WHERE id=?",
                        ((lambda v: v if v.startswith(("http://", "https://")) else None)(str(d.get("cover_url") or "").strip()), 1 if d.get("active", True) else 0, int(d["id"])))
        await c.execute("INSERT INTO audit(actor,action,details) VALUES(?,?,?)",
                        (f"web:{request['admin']['id']}", "game.save", json.dumps({"id": d["id"]})))
    return web.json_response({"ok": True})

@admin_only
async def products(request):
    rows = await db_all("""SELECT p.*, g.name gname FROM products p JOIN games g ON g.id=p.game_id ORDER BY g.sort, p.id""")
    return web.json_response([{**dict(r), "required_fields": json.loads(r["required_fields"])} for r in rows])

@admin_only
async def product_save(request):
    d = await body(request)
    try:
        price = round(float(d["price"]) * 100)
        if price <= 0:
            raise ValueError
        name = str(d["name"]).strip()[:120]
        if not name:
            raise ValueError
        game_id = int(d["game_id"])
    except (KeyError, ValueError, TypeError):
        return err("Проверьте название, игру и цену")
    fields = [str(f).strip()[:60] for f in (d.get("required_fields") or []) if str(f).strip()]
    img = str(d.get("image_url") or "").strip()
    if img and not img.startswith(("http://", "https://")):
        return err("Ссылка на изображение должна начинаться с http:// или https://")
    vals = (game_id, name, str(d.get("description") or "")[:1000], img or None,
            price, 1 if d.get("in_stock", True) else 0, 1 if d.get("active", True) else 0, json.dumps(fields, ensure_ascii=False),
            str(d.get("category") or "").strip()[:40])
    actor = f"web:{request['admin']['id']}"
    async with db_tx() as c:
        if d.get("id"):
            await c.execute("""UPDATE products SET game_id=?,name=?,description=?,image_url=?,price=?,in_stock=?,active=?,
                required_fields=?,category=? WHERE id=?""", (*vals, int(d["id"])))
            pid = int(d["id"])
        else:
            pid = (await c.execute("""INSERT INTO products(game_id,name,description,image_url,price,in_stock,active,required_fields,category)
                VALUES(?,?,?,?,?,?,?,?,?)""", vals)).lastrowid
        await c.execute("INSERT INTO audit(actor,action,details) VALUES(?,?,?)",
                        (actor, "product.save", json.dumps({"id": pid, "price": price})))
    return web.json_response({"ok": True, "id": pid})

@admin_only
async def product_delete(request):
    pid = int((await body(request)).get("id", 0))
    async with db_tx() as c:
        used = await (await c.execute("SELECT 1 FROM orders WHERE product_id=? LIMIT 1", (pid,))).fetchone()
        if used:
            await c.execute("UPDATE products SET active=0 WHERE id=?", (pid,))
            msg = "Есть заказы с этим товаром — он скрыт, а не удалён"
        else:
            await c.execute("DELETE FROM products WHERE id=?", (pid,))
            msg = "Удалён"
        await c.execute("INSERT INTO audit(actor,action,details) VALUES(?,?,?)",
                        (f"web:{request['admin']['id']}", "product.delete", json.dumps({"id": pid})))
    return web.json_response({"ok": True, "message": msg})

@admin_only
async def tickets(request):
    rows = await db_all("""SELECT t.id,t.category,t.order_num,t.status,t.created_at,u.username FROM tickets t
      JOIN users u ON u.id=t.user_id ORDER BY (t.status='NEW') DESC, t.id DESC LIMIT 200""")
    return web.json_response([dict(r) for r in rows])

@admin_only
async def admin_ticket_view(request):
    tid = int(request.match_info["id"])
    ms = await db_all("SELECT author,text,attachments,created_at FROM ticket_messages WHERE ticket_id=? ORDER BY id", (tid,))
    return web.json_response([{**dict(m), "attachments": json.loads(m["attachments"])} for m in ms])

@admin_only
async def ticket_reply(request):
    d = await body(request)
    text = str(d.get("text", "")).strip()[:3000]
    if not text:
        return err("Введите текст")
    tid = int(d.get("id", 0))
    async with db_tx() as c:
        if not await (await c.execute("SELECT 1 FROM tickets WHERE id=?", (tid,))).fetchone():
            return err("Не найдено", 404)
        await c.execute("INSERT INTO ticket_messages(ticket_id,author,text) VALUES(?,'ADMIN',?)", (tid, text))
        await c.execute("UPDATE tickets SET status='WAITING_REPLY' WHERE id=?", (tid,))
        await c.execute("INSERT INTO audit(actor,action,details) VALUES(?,?,?)",
                        (f"web:{request['admin']['id']}", "ticket.reply", json.dumps({"ticket": tid})))
    return web.json_response({"ok": True})

@admin_only
async def ticket_status(request):
    d = await body(request)
    if d.get("status") not in ("NEW", "IN_PROGRESS", "WAITING_REPLY", "RESOLVED", "CLOSED"):
        return err("Неверный статус")
    async with db_tx() as c:
        await c.execute("UPDATE tickets SET status=? WHERE id=?", (d["status"], int(d.get("id", 0))))
    return web.json_response({"ok": True})

@admin_only
async def users(request):
    q = request.query.get("q", "").strip()
    rows = await db_all("""SELECT id,username,role,balance,created_at,
      (SELECT COUNT(*) FROM orders WHERE user_id=users.id) orders FROM users
      WHERE username LIKE ? OR CAST(id AS TEXT)=? ORDER BY id DESC LIMIT 200""", (f"%{q}%", q))
    return web.json_response([dict(r) for r in rows])

@admin_only
async def user_balance(request):
    d = await body(request)
    try:
        delta, uid = round(float(d["amount"]) * 100), int(d["id"])
    except (KeyError, ValueError, TypeError):
        return err("Неверная сумма")
    if delta == 0:
        return err("Сумма не может быть нулевой")
    try:
        async with db_tx() as c:
            cur = await c.execute("UPDATE users SET balance=balance+? WHERE id=?", (delta, uid))
            if cur.rowcount == 0:
                return err("Пользователь не найден", 404)
            await c.execute("INSERT INTO balance_tx(user_id,delta,reason,note) VALUES(?,?,'ADMIN_ADJUST',?)",
                            (uid, delta, str(d.get("note") or "")[:200]))
            await c.execute("INSERT INTO audit(actor,action,details) VALUES(?,?,?)",
                            (f"web:{request['admin']['id']}", "balance.adjust", json.dumps({"user": uid, "delta": delta})))
    except Exception:
        return err("Баланс не может уйти в минус")
    return web.json_response({"ok": True})

@admin_only
async def admin_reviews(request):
    rows = await db_all("""SELECT r.id,r.rating,r.text,r.approved,r.created_at,u.username,p.name pname FROM reviews r
      JOIN users u ON u.id=r.user_id JOIN products p ON p.id=r.product_id ORDER BY r.approved, r.id DESC LIMIT 200""")
    return web.json_response([dict(r) for r in rows])

@admin_only
async def review_moderate(request):
    d = await body(request)
    rid = int(d.get("id", 0))
    async with db_tx() as c:
        if d.get("action") == "approve":
            await c.execute("UPDATE reviews SET approved=1 WHERE id=?", (rid,))
        elif d.get("action") == "delete":
            await c.execute("DELETE FROM reviews WHERE id=?", (rid,))
        else:
            return err("Неверное действие")
        await c.execute("INSERT INTO audit(actor,action,details) VALUES(?,?,?)",
                        (f"web:{request['admin']['id']}", "review." + d["action"], json.dumps({"review": rid})))
    return web.json_response({"ok": True})

@admin_only
async def finance(request):
    pays = await db_all("""SELECT p.id,p.amount,p.status,p.provider_id,p.created_at,u.username FROM payments p
      JOIN users u ON u.id=p.user_id ORDER BY p.id DESC LIMIT 100""")
    rewards = await db_all("""SELECT r.order_id,r.amount,r.created_at,u.username FROM referral_rewards r
      JOIN users u ON u.id=r.referrer_id ORDER BY r.id DESC LIMIT 100""")
    ledger = await db_all("""SELECT b.delta,b.reason,b.note,b.created_at,u.username FROM balance_tx b
      JOIN users u ON u.id=b.user_id ORDER BY b.id DESC LIMIT 100""")
    return web.json_response({"payments": [dict(r) for r in pays], "rewards": [dict(r) for r in rewards], "ledger": [dict(r) for r in ledger]})

@admin_only
async def admin_settings_get(request):
    return web.json_response(await get_settings())

@admin_only
async def settings_save(request):
    d = await body(request)
    async with db_tx() as c:
        for k in SETTING_DEFAULTS:
            if k in d:
                await c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                                (k, str(d[k]).strip()[:400] or SETTING_DEFAULTS[k]))
        await c.execute("INSERT INTO audit(actor,action,details) VALUES(?,?,?)",
                        (f"web:{request['admin']['id']}", "settings.save", "{}"))
    return web.json_response({"ok": True})

admin_routes = [
    web.get("/admin", page),
    web.get("/api/admin/stats", stats), web.get("/api/admin/orders", orders), web.post("/api/admin/orders/status", order_status),
    web.get("/api/admin/games", admin_games), web.post("/api/admin/games/save", game_save),
    web.get("/api/admin/products", products), web.post("/api/admin/products/save", product_save),
    web.post("/api/admin/products/delete", product_delete),
    web.get("/api/admin/tickets", tickets), web.get("/api/admin/tickets/{id:\\d+}", admin_ticket_view),
    web.post("/api/admin/tickets/reply", ticket_reply), web.post("/api/admin/tickets/status", ticket_status),
    web.get("/api/admin/reviews", admin_reviews), web.post("/api/admin/reviews/moderate", review_moderate),
    web.get("/api/admin/finance", finance),
    web.get("/api/admin/settings", admin_settings_get), web.post("/api/admin/settings", settings_save),
    web.get("/api/admin/users", users), web.post("/api/admin/users/balance", user_balance),
]

router = Router()
is_admin = lambda uid: uid in ADMIN_IDS

async def _refresh(cb: CallbackQuery, order_id: int):
    text, kb = await notify_order_card(order_id)
    try:
        await cb.message.edit_text(text, reply_markup=kb, disable_web_page_preview=True)
    except Exception:
        pass

@router.message(F.text == "/start")
async def start(m: Message):
    if is_admin(m.from_user.id):
        await m.answer(f"{em('ok','✅')} Бот магазина активен. Уведомления будут приходить сюда.")

@router.callback_query(F.data.startswith("o:"))
async def order_cb(cb: CallbackQuery):
    if not is_admin(cb.from_user.id):
        return await cb.answer("Нет доступа", show_alert=True)
    _, act, oid, *rest = cb.data.split(":")
    oid = int(oid)
    actor = f"tg:{cb.from_user.id}"
    try:
        if act == "ok":
            o = await db_one("SELECT status FROM orders WHERE id=?", (oid,))
            if o["status"] == "PENDING":
                return await cb.answer("Заказ ещё не оплачен. Если оплата пришла вне сайта — "
                                       "смените статус на «Оплачено» вручную.", show_alert=True)
            await set_order_status(oid, "PROCESSING", actor)
        elif act == "no":
            await set_order_status(oid, "CANCELLED", actor)
        elif act == "set":
            await set_order_status(oid, rest[0], actor)
        elif act == "st":
            rows = [[ib(STATUS_RU[s], "refresh", f"o:set:{oid}:{s}")]
                    for s in ("PAID", "PROCESSING", "COMPLETED", "REFUNDED")]
            rows.append([ib("Назад", "no", f"o:bk:{oid}")])
            await cb.message.edit_reply_markup(reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))
            return await cb.answer()
    except ValueError as e:
        return await cb.answer(str(e), show_alert=True)
    await _refresh(cb, oid)
    await cb.answer("Готово")

@router.callback_query(F.data.startswith("u:"))
async def user_cb(cb: CallbackQuery):
    if not is_admin(cb.from_user.id):
        return await cb.answer("Нет доступа", show_alert=True)
    uid = int(cb.data.split(":")[1])
    u = await db_one("""SELECT u.*, (SELECT COUNT(*) FROM orders WHERE user_id=u.id) orders,
        (SELECT COUNT(*) FROM users WHERE referred_by=u.id) refs FROM users u WHERE u.id=?""", (uid,))
    await cb.message.answer(
        f"<b>{em('user','👤')} Покупатель</b>\n\n{em('tag','🏷')} ID: <code>{u['id']}</code>\n"
        f"{em('user','👤')} Имя: {esc(u['username'])}\n{em('wallet','👛')} Баланс: {rub(u['balance'])}\n"
        f"{em('box','📦')} Заказов: {u['orders']}\n{em('people','👥')} Приглашённых: {u['refs']}\n"
        f"{em('cal','📅')} Регистрация: {esc(u['created_at'])} UTC")
    await cb.answer()

@router.callback_query(F.data.startswith("t:"))
async def ticket_cb(cb: CallbackQuery):
    if not is_admin(cb.from_user.id):
        return await cb.answer("Нет доступа", show_alert=True)
    _, act, tid = cb.data.split(":")
    tid = int(tid)
    t = await db_one("SELECT * FROM tickets WHERE id=?", (tid,))
    if act == "re":
        await cb.message.answer(
            f"{em('write','✍')} Ответ на обращение #T{tid}. Ответьте реплаем на это сообщение — текст уйдёт пользователю.",
            reply_markup=ForceReply(selective=True))
    elif act == "cl":
        async with db_tx() as c:
            await c.execute("UPDATE tickets SET status='CLOSED' WHERE id=?", (tid,))
            await c.execute("INSERT INTO audit(actor,action,details) VALUES(?,?,?)",
                            (f"tg:{cb.from_user.id}", "ticket.close", f'{{"ticket":{tid}}}'))
        await cb.message.answer(f"{em('ok','✅')} Обращение #T{tid} закрыто")
    elif act == "o" and t["order_num"]:
        if await db_one("SELECT 1 FROM orders WHERE id=?", (t["order_num"],)):
            text, kb = await notify_order_card(t["order_num"])
            await cb.message.answer(text, reply_markup=kb)
        else:
            await cb.message.answer("Заказ не найден")
    await cb.answer()

@router.message(F.reply_to_message, F.text)
async def admin_reply(m: Message):
    if not is_admin(m.from_user.id):
        return
    found = re.search(r"#T(\d+)", m.reply_to_message.text or "")
    if not found:
        return
    tid = int(found.group(1))
    if not await db_one("SELECT 1 FROM tickets WHERE id=?", (tid,)):
        return await m.answer("Обращение не найдено")
    async with db_tx() as c:
        await c.execute("INSERT INTO ticket_messages(ticket_id,author,text) VALUES(?,'ADMIN',?)", (tid, m.text[:3000]))
        await c.execute("UPDATE tickets SET status='WAITING_REPLY' WHERE id=?", (tid,))
        await c.execute("INSERT INTO audit(actor,action,details) VALUES(?,?,?)",
                        (f"tg:{m.from_user.id}", "ticket.reply", f'{{"ticket":{tid}}}'))
    await m.answer(f"{em('ok','✅')} Ответ отправлен пользователю (#T{tid})")

@router.callback_query(F.data.startswith("r:"))
async def review_cb(cb: CallbackQuery):
    if not is_admin(cb.from_user.id):
        return await cb.answer("Нет доступа", show_alert=True)
    _, act, rid = cb.data.split(":")
    async with db_tx() as c:
        if act == "ok":
            await c.execute("UPDATE reviews SET approved=1 WHERE id=?", (int(rid),))
        else:
            await c.execute("DELETE FROM reviews WHERE id=?", (int(rid),))
        await c.execute("INSERT INTO audit(actor,action,details) VALUES(?,?,?)",
                        (f"tg:{cb.from_user.id}", "review." + act, f'{{"review":{rid}}}'))
    await cb.message.edit_reply_markup(reply_markup=None)
    await cb.message.answer(f"{em('ok','✅')} Отзыв {'опубликован' if act == 'ok' else 'удалён'}")
    await cb.answer()

BIN_DIR = Path(__file__).resolve().parent / "bin"
BASE_URL = "https://github.com/cloudflare/cloudflared/releases/latest/download/"
URL_RE = re.compile(r"https://[a-z0-9-]+\.trycloudflare\.com")
EXE = "cloudflared.exe" if sys.platform == "win32" else "cloudflared"


def _arch() -> str:
    m = platform.machine().lower()
    if m in ("x86_64", "amd64"):
        return "amd64"
    if m in ("aarch64", "arm64"):
        return "arm64"
    if m in ("i386", "i686", "x86"):
        return "386"
    if m.startswith("arm"):
        return "arm"
    raise RuntimeError(f"неизвестная архитектура: {m}")


def _asset() -> str:
    arch = _arch()
    if sys.platform == "win32":
        return f"cloudflared-windows-{arch}.exe"
    if sys.platform == "darwin":
        return f"cloudflared-darwin-{arch}.tgz"
    return f"cloudflared-linux-{arch}"


def tunnel_find() -> str | None:
    found = shutil.which("cloudflared")
    if found:
        return found
    local = BIN_DIR / EXE
    return str(local) if local.exists() else None


def tunnel_download() -> str:
    asset = _asset()
    url = BASE_URL + asset
    logging.info("cloudflared не найден, скачиваю %s", url)
    BIN_DIR.mkdir(exist_ok=True)
    target = BIN_DIR / EXE
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with tempfile.TemporaryDirectory() as tmp:
        raw = Path(tmp) / asset
        with urllib.request.urlopen(req, timeout=120) as r, open(raw, "wb") as f:
            shutil.copyfileobj(r, f)
        if asset.endswith(".tgz"):
            with tarfile.open(raw) as t:
                member = next(m for m in t.getmembers() if m.name.endswith("cloudflared"))
                with t.extractfile(member) as src, open(target, "wb") as dst:
                    shutil.copyfileobj(src, dst)
        else:
            shutil.copyfile(raw, target)
    target.chmod(target.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    logging.info("cloudflared скачан: %s", target)
    return str(target)


async def _read_url(proc: asyncio.subprocess.Process) -> str:
    while True:
        line = await proc.stderr.readline()
        if not line:
            raise RuntimeError("cloudflared завершился, не выдав ссылку")
        m = URL_RE.search(line.decode(errors="ignore"))
        if m:
            return m.group(0)


async def _drain(proc: asyncio.subprocess.Process) -> None:
    while await proc.stderr.readline():
        pass


async def tunnel_start(port: int) -> tuple[asyncio.subprocess.Process, str]:
    path = tunnel_find() or await asyncio.to_thread(tunnel_download)
    proc = await asyncio.create_subprocess_exec(
        path, "tunnel", "--no-autoupdate", "--url", f"http://127.0.0.1:{port}",
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        url = await asyncio.wait_for(_read_url(proc), 60)
    except BaseException:
        await tunnel_stop(proc)
        raise
    asyncio.create_task(_drain(proc))
    return proc, url


async def tunnel_stop(proc: asyncio.subprocess.Process | None) -> None:
    if proc is None or proc.returncode is not None:
        return
    proc.terminate()
    try:
        await asyncio.wait_for(proc.wait(), 5)
    except asyncio.TimeoutError:
        proc.kill()

async def main():
    global bot
    logging.basicConfig(level=logging.INFO)
    await db_init()
    runner = web.AppRunner(make_app())
    await runner.setup()
    await web.TCPSite(runner, HOST, PORT).start()
    logging.info("Сайт: http://%s:%s", HOST, PORT)
    proc = None
    if TUNNEL:
        try:
            proc, url = await tunnel_start(PORT)
            logging.info("Публичная ссылка: %s", url)
        except Exception as e:
            logging.warning("Cloudflare Tunnel не запущен: %s", e)
    try:
        if not BOT_TOKEN:
            logging.warning("TELEGRAM_BOT_TOKEN не задан — работает только сайт")
            await asyncio.Event().wait()
        bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
        dp = Dispatcher()
        dp.include_router(router)
        await dp.start_polling(bot)
    finally:
        await tunnel_stop(proc)



def cli_make_admin(username):
    c = sqlite3.connect(DB_PATH)
    n = c.execute("UPDATE users SET role='ADMIN' WHERE username=?", (username,)).rowcount
    c.commit()
    print("Готово" if n else "Пользователь не найден")


def cli_add_product(slug, name, price, desc, *fields):
    c = sqlite3.connect(DB_PATH)
    g = c.execute("SELECT id FROM games WHERE slug=?", (slug,)).fetchone()
    if not g: sys.exit("Игра не найдена")
    c.execute("INSERT INTO products(game_id,name,description,price,required_fields) VALUES(?,?,?,?,?)",
              (g[0], name, desc, int(float(price) * 100), json.dumps(list(fields), ensure_ascii=False)))
    c.commit(); print("Товар добавлен")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "make-admin":
        cli_make_admin(*sys.argv[2:3])
    elif cmd == "add-product":
        cli_add_product(*sys.argv[2:])
    else:
        asyncio.run(main())
