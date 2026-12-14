# SAFE DIGITAL STORE BOT
# Features: public user menu, admin-only panel, Force Join management,
# manual deposit proof review, balance crediting, and approval notifications.
# No OTP collection, login-session handling, or account-access features.

import asyncio
import html
import logging
import os
import sqlite3
from datetime import datetime, timezone

from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import CommandStart, Command
from aiogram.types import (
    Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton
)

BOT_TOKEN = os.getenv("9218174877:AAE1KCi_QwOpYWtQmKrJlSVxK-uVUJS8wUU", "").strip()
ADMIN_ID = int(os.getenv("9260949324", "0"))
LOG_CHANNEL_ID = int(os.getenv("-1006043507569", "0"))
SUPPORT_USERNAME = os.getenv("@NotSoBrokens", "").strip().lstrip("@")
PAYMENT_DETAILS = os.getenv("babita.8743@ptaxis", "Contact admin for payment details.")
DB_PATH = os.getenv("DB_PATH", "safe_store_bot.db")

if not BOT_TOKEN or not ADMIN_ID:
    raise SystemExit(
        "Set BOT_TOKEN and ADMIN_ID first. Example:\n"
        "export BOT_TOKEN='YOUR_NEW_BOTFATHER_TOKEN'\n"
        "export ADMIN_ID='YOUR_TELEGRAM_USER_ID'\n"
        "export LOG_CHANNEL_ID='-1001234567890'"
    )

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
log = logging.getLogger("safe-store")

db = sqlite3.connect(DB_PATH)
db.row_factory = sqlite3.Row
db.execute("PRAGMA journal_mode=WAL")
db.executescript("""
CREATE TABLE IF NOT EXISTS users (
    user_id INTEGER PRIMARY KEY,
    username TEXT DEFAULT '',
    balance REAL DEFAULT 0,
    joined_at TEXT DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS force_channels (
    chat_id TEXT PRIMARY KEY,
    title TEXT DEFAULT '',
    enabled INTEGER DEFAULT 1
);
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS deposits (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    amount REAL NOT NULL,
    proof_file_id TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
    reviewed_at TEXT DEFAULT ''
);
""")
db.commit()

bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
user_states = {}  # user_id -> {"step": "amount" | "proof", "amount": number}


def is_admin(user_id: int) -> bool:
    return user_id == ADMIN_ID


def ensure_user(user):
    username = user.username or ""
    db.execute(
        "INSERT INTO users(user_id, username) VALUES(?, ?) "
        "ON CONFLICT(user_id) DO UPDATE SET username=excluded.username",
        (user.id, username)
    )
    db.commit()


def user_menu():
    # Telegram does not support arbitrary per-button colours.
    # Emoji + clear labels provide a colourful appearance in Telegram clients.
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🛍️ Store", callback_data="store"),
            InlineKeyboardButton(text="💰 Deposit", callback_data="deposit")
        ],
        [
            InlineKeyboardButton(text="👤 My Profile", callback_data="profile"),
            InlineKeyboardButton(text="📞 Support", callback_data="support")
        ],
    ])


def admin_menu():
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="📢 Force Join", callback_data="admin_force"),
            InlineKeyboardButton(text="📥 Pending Deposits", callback_data="admin_pending")
        ],
        [
            InlineKeyboardButton(text="📊 Statistics", callback_data="admin_stats"),
            InlineKeyboardButton(text="🔙 User Menu", callback_data="home")
        ],
    ])


def force_menu():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="➕ Add Channel", callback_data="force_add")],
        [InlineKeyboardButton(text="📋 List / Toggle Channels", callback_data="force_list")],
        [InlineKeyboardButton(text="🗑️ Remove Channel", callback_data="force_remove")],
        [InlineKeyboardButton(text="🔙 Admin Panel", callback_data="admin_home")]
    ])


def get_enabled_channels():
    return db.execute(
        "SELECT chat_id, title FROM force_channels WHERE enabled=1 ORDER BY title"
    ).fetchall()


async def joined_all(user_id: int) -> bool:
    for row in get_enabled_channels():
        try:
            member = await bot.get_chat_member(row["chat_id"], user_id)
            if member.status in ("left", "kicked"):
                return False
        except Exception as exc:
            log.warning("Force-join check failed for %s: %s", row["chat_id"], exc)
            return False
    return True


async def force_prompt(message: Message):
    rows = get_enabled_channels()
    buttons = []
    for row in rows:
        try:
            chat = await bot.get_chat(row["chat_id"])
            if chat.username:
                buttons.append([InlineKeyboardButton(
                    text=f"📣 Join {row['title'] or chat.title or chat.username}",
                    url=f"https://t.me/{chat.username}"
                )])
        except Exception:
            continue
    buttons.append([InlineKeyboardButton(text="✅ I Joined — Check Again", callback_data="check_join")])
    await message.answer(
        "🔒 <b>Channel Join Required</b>\n\n"
        "Bot use karne se pehle listed channel(s) join karo, phir Check Again dabao.",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons)
    )


async def require_join_message(message: Message) -> bool:
    if is_admin(message.from_user.id):
        return True
    if not await joined_all(message.from_user.id):
        await force_prompt(message)
        return False
    return True


@dp.message(CommandStart())
async def start(message: Message):
    ensure_user(message.from_user)
    if not await require_join_message(message):
        return
    text = (
        "✨ <b>WELCOME TO DIGITAL STORE</b>\n\n"
        "Neeche diye gaye buttons se menu use karo.\n"
        "💰 Deposit request admin approval ke baad balance mein add hogi."
    )
    await message.answer(text, reply_markup=user_menu())


@dp.message(Command("admin"))
async def admin_command(message: Message):
    if not is_admin(message.from_user.id):
        return await message.answer("⛔ Admin access only.")
    await message.answer("🛡️ <b>ADMIN CONTROL PANEL</b>", reply_markup=admin_menu())


@dp.callback_query(F.data == "check_join")
async def check_join(call: CallbackQuery):
    if await joined_all(call.from_user.id) or is_admin(call.from_user.id):
        await call.answer("✅ Join verified!", show_alert=True)
        await call.message.answer("✨ Welcome! Choose an option:", reply_markup=user_menu())
    else:
        await call.answer("Pehle required channel join karo.", show_alert=True)


@dp.callback_query(F.data == "home")
async def home(call: CallbackQuery):
    if not is_admin(call.from_user.id) and not await joined_all(call.from_user.id):
        await call.answer("Required channel join karo pehle.", show_alert=True)
        return
    await call.message.edit_text("✨ <b>MAIN MENU</b>", reply_markup=user_menu())
    await call.answer()


@dp.callback_query(F.data == "store")
async def store(call: CallbackQuery):
    if not is_admin(call.from_user.id) and not await joined_all(call.from_user.id):
        await call.answer("Required channel join karo pehle.", show_alert=True)
        return
    await call.answer()
    await call.message.answer(
        "🛍️ <b>STORE</b>\n\nStore items yahan admin apne legitimate digital products ke liye add kar sakta hai.\n"
        "Abhi deposit aur balance features active hain."
    )


@dp.callback_query(F.data == "profile")
async def profile(call: CallbackQuery):
    ensure_user(call.from_user)
    row = db.execute(
        "SELECT balance FROM users WHERE user_id=?", (call.from_user.id,)
    ).fetchone()
    await call.answer()
    await call.message.answer(
        f"👤 <b>MY PROFILE</b>\n\n"
        f"🆔 User ID: <code>{call.from_user.id}</code>\n"
        f"💎 Balance: <b>₹{float(row['balance']):.2f}</b>"
    )


@dp.callback_query(F.data == "support")
async def support(call: CallbackQuery):
    await call.answer()
    if SUPPORT_USERNAME:
        kb = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="📞 Contact Support", url=f"https://t.me/{SUPPORT_USERNAME}")
        ]])
        await call.message.answer("Need help? Support team se contact karo.", reply_markup=kb)
    else:
        await call.message.answer("📞 Support ke liye admin ko message karo.")


@dp.callback_query(F.data == "deposit")
async def deposit_start(call: CallbackQuery):
    if not is_admin(call.from_user.id) and not await joined_all(call.from_user.id):
        await call.answer("Required channel join karo pehle.", show_alert=True)
        return
    user_states[call.from_user.id] = {"step": "amount"}
    await call.answer()
    await call.message.answer(
        "💰 <b>NEW DEPOSIT</b>\n\n"
        "Payment details:\n<code>" + html.escape(PAYMENT_DETAILS) + "</code>\n\n"
        "Ab deposit amount INR mein bhejo. Example: <code>100</code>"
    )


@dp.message()
async def text_and_proof_handler(message: Message):
    uid = message.from_user.id
    state = user_states.get(uid)
    if not state:
        return
    if state.get("step") == "force_add" and is_admin(uid):
        raw = (message.text or "").strip()
        try:
            chat = await bot.get_chat(raw)
            chat_id = str(chat.id)
            title = chat.title or chat.username or chat_id
            db.execute(
                "INSERT INTO force_channels(chat_id, title, enabled) VALUES(?,?,1) "
                "ON CONFLICT(chat_id) DO UPDATE SET title=excluded.title, enabled=1",
                (chat_id, title)
            )
            db.commit()
            user_states.pop(uid, None)
            return await message.answer(
                f"✅ Force Join channel added: <b>{html.escape(title)}</b>\\n"
                "Confirm bot is an admin in that channel.",
                reply_markup=force_menu()
            )
        except Exception as exc:
            log.warning("Force channel add failed: %s", exc)
            return await message.answer(
                "⚠️ Channel nahi mila. @username ya -100... chat ID check karo. "
                "Bot ko channel mein add/admin karna bhi zaroori hai."
            )
    if state["step"] == "amount":
        try:
            amount = float((message.text or "").replace(",", "").strip())
            if amount <= 0 or amount > 1000000:
                raise ValueError
        except (ValueError, TypeError):
            return await message.answer("⚠️ Valid amount bhejo. Example: 100")
        state["amount"] = round(amount, 2)
        state["step"] = "proof"
        return await message.answer(
            f"✅ Amount: <b>₹{amount:.2f}</b>\n\n"
            "Ab payment ka screenshot/photo bhejo. Admin verify karke approve ya reject karega."
        )

    if state["step"] == "proof":
        if not message.photo:
            return await message.answer("📸 Payment screenshot photo ke roop mein bhejo.")
        amount = state["amount"]
        file_id = message.photo[-1].file_id
        cur = db.execute(
            "INSERT INTO deposits(user_id, amount, proof_file_id) VALUES(?,?,?)",
            (uid, amount, file_id)
        )
        dep_id = cur.lastrowid
        db.commit()
        user_states.pop(uid, None)
        await message.answer(
            f"🕒 Deposit request <b>#{dep_id}</b> submit ho gayi.\n"
            "Admin verification ke baad result milega."
        )
        username = ("@" + message.from_user.username) if message.from_user.username else "Not set"
        caption = (
            "📥 <b>NEW DEPOSIT REQUEST</b>\n\n"
            f"🆔 User ID: <code>{uid}</code>\n"
            f"👤 Username: {html.escape(username)}\n"
            f"💵 Amount: <b>₹{amount:.2f}</b>\n"
            f"🧾 Deposit ID: <code>{dep_id}</code>\n"
            "🟡 Status: Pending"
        )
        kb = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="✅ Approve", callback_data=f"dep_ok:{dep_id}"),
            InlineKeyboardButton(text="❌ Reject", callback_data=f"dep_no:{dep_id}")
        ]])
        try:
            await bot.send_photo(ADMIN_ID, file_id, caption=caption, reply_markup=kb)
        except Exception as exc:
            log.exception("Could not send deposit to admin: %s", exc)
            await message.answer("⚠️ Request save ho gayi, lekin admin ko notify nahi kar paya. Admin se contact karo.")
        if LOG_CHANNEL_ID:
            try:
                await bot.send_message(LOG_CHANNEL_ID, caption)
            except Exception as exc:
                log.warning("Initial deposit log failed: %s", exc)


@dp.callback_query(F.data.startswith("dep_ok:"))
async def approve_deposit(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        return await call.answer("Admin only.", show_alert=True)
    dep_id = int(call.data.split(":")[1])
    row = db.execute("SELECT * FROM deposits WHERE id=?", (dep_id,)).fetchone()
    if not row:
        return await call.answer("Deposit not found.", show_alert=True)
    if row["status"] != "pending":
        return await call.answer("Already reviewed.", show_alert=True)

    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    db.execute("UPDATE deposits SET status='approved', reviewed_at=? WHERE id=?", (now, dep_id))
    db.execute("UPDATE users SET balance=balance+? WHERE user_id=?", (row["amount"], row["user_id"]))
    db.commit()

    user = await bot.get_chat(row["user_id"])
    username = ("@" + user.username) if user.username else "Not set"
    amount = float(row["amount"])
    notice = (
        "✅ <b>DEPOSIT APPROVED</b>\n\n"
        f"🆔 User ID: <code>{row['user_id']}</code>\n"
        f"👤 Username: {html.escape(username)}\n"
        f"💵 Amount Paid: <b>₹{amount:.2f}</b>\n"
        f"🧾 Deposit ID: <code>{dep_id}</code>\n"
        "💳 Method: Manual payment proof\n"
        f"🕒 Approved: {now}\n"
        "🟢 Status: Approved"
    )
    try:
        await bot.send_message(row["user_id"], f"🎉 Your deposit of ₹{amount:.2f} has been approved and added to your balance.")
    except Exception:
        pass
    if LOG_CHANNEL_ID:
        try:
            await bot.send_message(LOG_CHANNEL_ID, notice)
        except Exception as exc:
            log.warning("Approval channel notification failed: %s", exc)
    await call.message.edit_caption((call.message.caption or "") + "\n\n✅ APPROVED")
    await call.answer("Deposit approved and balance credited.")


@dp.callback_query(F.data.startswith("dep_no:"))
async def reject_deposit(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        return await call.answer("Admin only.", show_alert=True)
    dep_id = int(call.data.split(":")[1])
    row = db.execute("SELECT * FROM deposits WHERE id=?", (dep_id,)).fetchone()
    if not row:
        return await call.answer("Deposit not found.", show_alert=True)
    if row["status"] != "pending":
        return await call.answer("Already reviewed.", show_alert=True)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    db.execute("UPDATE deposits SET status='rejected', reviewed_at=? WHERE id=?", (now, dep_id))
    db.commit()
    try:
        await bot.send_message(row["user_id"], f"❌ Your deposit request #{dep_id} was rejected. Please contact admin if you need help.")
    except Exception:
        pass
    await call.message.edit_caption((call.message.caption or "") + "\n\n❌ REJECTED")
    await call.answer("Deposit rejected.")


@dp.callback_query(F.data == "admin_home")
async def admin_home(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        return await call.answer("Admin only.", show_alert=True)
    await call.message.edit_text("🛡️ <b>ADMIN CONTROL PANEL</b>", reply_markup=admin_menu())
    await call.answer()


@dp.callback_query(F.data == "admin_force")
async def admin_force(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        return await call.answer("Admin only.", show_alert=True)
    await call.message.edit_text("📢 <b>FORCE JOIN MANAGEMENT</b>", reply_markup=force_menu())
    await call.answer()


@dp.callback_query(F.data == "force_add")
async def force_add(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        return await call.answer("Admin only.", show_alert=True)
    user_states[call.from_user.id] = {"step": "force_add"}
    await call.answer()
    await call.message.answer(
        "➕ Channel ka @username ya numeric chat ID bhejo.\n"
        "Bot ko us channel ka admin banana zaroori hai."
    )


@dp.callback_query(F.data == "force_list")
async def force_list(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        return await call.answer("Admin only.", show_alert=True)
    rows = db.execute("SELECT * FROM force_channels ORDER BY title").fetchall()
    if not rows:
        await call.message.answer("Abhi koi Force Join channel add nahi hai.")
    for r in rows:
        status = "🟢 ON" if r["enabled"] else "🔴 OFF"
        kb = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(
                text=("🔴 Turn OFF" if r["enabled"] else "🟢 Turn ON"),
                callback_data=f"force_toggle:{r['chat_id']}"
            )
        ]])
        await call.message.answer(
            f"📢 <b>{html.escape(r['title'] or r['chat_id'])}</b>\n"
            f"ID: <code>{html.escape(r['chat_id'])}</code>\nStatus: {status}",
            reply_markup=kb
        )
    await call.answer()


@dp.callback_query(F.data == "force_remove")
async def force_remove_start(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        return await call.answer("Admin only.", show_alert=True)
    rows = db.execute("SELECT chat_id, title FROM force_channels").fetchall()
    if not rows:
        return await call.answer("No channels to remove.", show_alert=True)
    buttons = [[InlineKeyboardButton(
        text=f"🗑️ {r['title'] or r['chat_id']}",
        callback_data=f"force_del:{r['chat_id']}"
    )] for r in rows]
    await call.message.answer("Remove which channel?", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
    await call.answer()


@dp.callback_query(F.data.startswith("force_toggle:"))
async def force_toggle(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        return await call.answer("Admin only.", show_alert=True)
    chat_id = call.data.split(":", 1)[1]
    db.execute(
        "UPDATE force_channels SET enabled=CASE enabled WHEN 1 THEN 0 ELSE 1 END WHERE chat_id=?",
        (chat_id,)
    )
    db.commit()
    await call.answer("Force Join setting updated.")
    await force_list(call)


@dp.callback_query(F.data.startswith("force_del:"))
async def force_del(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        return await call.answer("Admin only.", show_alert=True)
    chat_id = call.data.split(":", 1)[1]
    db.execute("DELETE FROM force_channels WHERE chat_id=?", (chat_id,))
    db.commit()
    await call.answer("Channel removed.")
    await force_list(call)


@dp.callback_query(F.data == "admin_pending")
async def admin_pending(call: CallbackQuery):
    if not is_admin(call.from_user.id):
        return await call.answer("Admin only.", show_alert=True)
    rows = db.execute(
        "SELECT id, user_id, amount FROM deposits WHERE status='pending' ORDER BY id DESC LIMIT 20"
    ).fetchall()
    if not rows:
        await call.message.answer("✅ No pending deposits.")
    for r in rows:
        kb = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="✅ Approve", callback_data=f"dep_ok:{r['id']}"),
            InlineKeyboardButton(text="❌ Reject", callback_data=f"dep_no:{r['
