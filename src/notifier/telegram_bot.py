import asyncio
import logging
from typing import Any

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
)

from src.analyzer.cluster import run_clustering_batch
from src.analyzer.scorer import generate_deep_dive, run_scoring_batch
from src.analyzer.supplier_check import run_supplier_check_batch
from src.config import settings
from src.db import (
    create_custom_topic,
    get_top_unnotified_opportunities,
    list_content_assets,
    list_custom_topics,
    mark_opportunities_notified,
    set_opportunity_decision,
    update_content_asset,
    upsert_smoke_test,
)
from src.growth.content_director import generate_content_pack, generate_trojan_horse
from src.growth.distribution import (
    check_threads_token_expiry,
    generate_sniper_drafts,
    publish_approved_threads,
)
from src.ingest.topics import expand_topic_keywords, run_focus_topics_ingest
from src.state import office_state

logger = logging.getLogger(__name__)


def _build_opportunity_keyboard(opp_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("Simpan", callback_data=f"decision:SHORTLIST:{opp_id}"),
                InlineKeyboardButton("Bedah MVP", callback_data=f"decision:DEEP_DIVE:{opp_id}"),
                InlineKeyboardButton("Buang", callback_data=f"decision:ARCHIVE:{opp_id}"),
            ],
            [
                InlineKeyboardButton("Smoke Test", callback_data=f"decision:SMOKE_TEST:{opp_id}"),
                InlineKeyboardButton("Launch", callback_data=f"decision:LAUNCH:{opp_id}"),
            ],
        ]
    )


def _format_opportunity_message(opp: dict[str, Any], rank: int) -> str:
    return (
        f"#{rank} [{opp['score_total']:.1f}/100] {opp['title']}\n"
        f"Tipe: {opp['product_type']} | Sinyal: {opp['signal_type']} | Scope: {opp['market_scope']}\n"
        f"Aksi: {opp['recommended_action']} | Bukti: {opp['evidence_count']} sinyal\n\n"
        f"{opp['brief_markdown']}"
    )[:3900]


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.message:
        await update.message.reply_text(
            "NexGap Executive Assistant aktif.\n"
            "Perintah tersedia:\n"
            "/status - Cek status 9 karyawan AI\n"
            "/top - Kirim Top 3 peluang terbaru\n"
            "/riset <topik> - Tambah & riset topik khusus sekarang\n"
            "/topik - Lihat daftar Focus Topics aktif\n"
            "/konten - Lihat draf konten Growth Wing\n"
            "/trojan - Buat 1 draf Trojan Horse dari data aktual\n"
            "/publish - Publish 1 post Threads APPROVED (patuhi cap harian)\n"
            "/token - Cek sisa masa berlaku token Meta Threads"
        )


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    snap = office_state.get_snapshot()
    lines = [f"NexGap Virtual Office (LLM: {snap['active_llm_provider']})"]
    for w in snap["workers"]:
        lines.append(f"- {w['name']}: {w['status']} ({w['current_task']})")
    await update.message.reply_text("\n".join(lines))


async def cmd_top(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    opps = get_top_unnotified_opportunities(limit=3)
    if not opps:
        await update.message.reply_text("Belum ada peluang baru yang menunggu review.")
        return
    sent_ids: list[int] = []
    for idx, opp in enumerate(opps, start=1):
        await update.message.reply_text(
            _format_opportunity_message(opp, idx),
            reply_markup=_build_opportunity_keyboard(opp["id"]),
        )
        sent_ids.append(opp["id"])
    mark_opportunities_notified(sent_ids)


async def cmd_topik(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    topics = list_custom_topics(active_only=False)
    if not topics:
        await update.message.reply_text("Belum ada Focus Topic. Tambah lewat /riset <topik>.")
        return
    lines = ["Daftar Focus Topics:"]
    for t in topics:
        lines.append(f"- [{t['status']}] {t['topic']} ({', '.join(t.get('queries', [])[:3])})")
    await update.message.reply_text("\n".join(lines))


async def cmd_riset(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    topic = " ".join(context.args or []).strip()
    if not topic:
        await update.message.reply_text("Gunakan format: /riset <topik>\nContoh: /riset aplikasi pendidikan anak SD")
        return

    await update.message.reply_text(f"Menyiapkan riset topik: '{topic}'...")

    def _run_job() -> tuple[int, int]:
        queries = expand_topic_keywords(topic)
        row = create_custom_topic(topic, queries)
        row["queries"] = queries
        inserted = run_focus_topics_ingest(row)
        run_clustering_batch(batch_size=20)
        run_supplier_check_batch(limit=10)
        scored = run_scoring_batch(limit=10)
        return inserted, scored

    inserted, scored = await asyncio.to_thread(_run_job)
    await update.message.reply_text(
        f"Riset '{topic}' selesai.\n"
        f"Sinyal baru masuk: {inserted} | Peluang baru diskor: {scored}.\n"
        f"Ketik /top atau buka Dashboard Virtual Office untuk review."
    )


async def cmd_konten(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    assets = list_content_assets(status="DRAFT", limit=5)
    if not assets:
        await update.message.reply_text("Belum ada draf konten menunggu review.")
        return
    for a in assets:
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("Approve", callback_data=f"asset:APPROVED:{a['id']}"),
                    InlineKeyboardButton("Skip", callback_data=f"asset:SKIPPED:{a['id']}"),
                ]
            ]
        )
        link_line = f"\nURL asli: {a['target_url']}" if a.get("target_url") else ""
        text = f"[#{a['id']} · {a['channel'].upper()} · {a['language']}] {a['title']}{link_line}\n\n{a['body_markdown']}"
        await update.message.reply_text(text[:3900], reply_markup=kb)


async def cmd_trojan(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    lang = "EN" if (context.args and context.args[0].upper() == "EN") else "ID"
    await update.message.reply_text(f"Alya sedang menyusun draf Trojan Horse ({lang}) dari data aktual SQLite...")
    asset = await asyncio.to_thread(generate_trojan_horse, lang)
    if not asset:
        await update.message.reply_text("Gagal membuat draf Trojan Horse (cek API key LLM / cooldown).")
        return
    kb = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("Approve", callback_data=f"asset:APPROVED:{asset['id']}"),
                InlineKeyboardButton("Skip", callback_data=f"asset:SKIPPED:{asset['id']}"),
            ]
        ]
    )
    await update.message.reply_text(f"{asset['title']}\n\n{asset['body_markdown']}"[:3900], reply_markup=kb)


async def cmd_token(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    status = check_threads_token_expiry()
    await update.message.reply_text(status["message"])


async def cmd_publish(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    await update.message.reply_text("Bagas sedang memproses antrean Threads APPROVED...")
    res = await asyncio.to_thread(publish_approved_threads, 1)
    if res.get("published", 0) > 0:
        await update.message.reply_text(f"Berhasil publish {res['published']} post Threads! ID: {', '.join(res.get('post_ids', []))}")
    else:
        detail = res.get("reason") or "; ".join(res.get("errors", [])) or "Tidak ada post dipublikasikan."
        await update.message.reply_text(f"Info publish: {detail}")


async def handle_decision_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not query or not query.data:
        return
    await query.answer()

    parts = query.data.split(":")
    if len(parts) != 3 or parts[0] != "decision":
        return

    decision = parts[1]
    opp_id = int(parts[2])
    set_opportunity_decision(opp_id, decision)

    if decision == "SHORTLIST":
        await query.edit_message_reply_markup(reply_markup=None)
        await query.message.reply_text(f"Peluang #{opp_id} disimpan ke SHORTLIST.")
    elif decision == "ARCHIVE":
        await query.edit_message_reply_markup(reply_markup=None)
        await query.message.reply_text(f"Peluang #{opp_id} diarsipkan (ARCHIVE).")
    elif decision == "DEEP_DIVE":
        await query.message.reply_text(f"Menyusun Bedah MVP & Supplier untuk peluang #{opp_id}...")
        breakdown, was_cached = generate_deep_dive(opp_id)
        prefix = "[Tersimpan]\n\n" if was_cached else ""
        await query.message.reply_text((prefix + breakdown)[:3900])
    elif decision in ("SMOKE_TEST", "LAUNCH"):
        if decision == "SMOKE_TEST":
            upsert_smoke_test(opp_id, goal_signups=50, deadline_days=7)
        await query.message.reply_text(
            f"Peluang #{opp_id} ditandai {decision}. Alya & Bagas sedang menyusun paket konten..."
        )

        def _gen():
            pack = generate_content_pack(opp_id)
            sniper = generate_sniper_drafts(opp_id=opp_id, limit=2)
            return len(pack), len(sniper)

        pack_n, sniper_n = await asyncio.to_thread(_gen)
        await query.message.reply_text(
            f"Growth Wing selesai: {pack_n} aset konten + {sniper_n} draf sniper dibuat. Cek via /konten atau Growth Studio."
        )


async def handle_asset_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not query or not query.data:
        return
    await query.answer()

    parts = query.data.split(":")
    if len(parts) != 3 or parts[0] != "asset":
        return

    new_status = parts[1]
    asset_id = int(parts[2])
    update_content_asset(asset_id, status=new_status)
    await query.edit_message_reply_markup(reply_markup=None)
    await query.message.reply_text(f"Draf konten #{asset_id} diubah ke status {new_status}.")


async def send_daily_digest(app: Application) -> int:
    if not settings.telegram_chat_id:
        logger.warning("[ExecAssistant] TELEGRAM_CHAT_ID not configured; skipping digest.")
        return 0

    office_state.set_worker_status("exec_assistant", "WORKING", "Sending Top 3 Telegram digest")
    opps = get_top_unnotified_opportunities(limit=3)
    if not opps:
        office_state.set_worker_status("exec_assistant", "IDLE", "No new opportunities for digest")
        return 0

    sent_ids: list[int] = []
    try:
        tok = check_threads_token_expiry()
        if tok.get("warning"):
            await app.bot.send_message(chat_id=settings.telegram_chat_id, text=tok["message"])
        for idx, opp in enumerate(opps, start=1):
            await app.bot.send_message(
                chat_id=settings.telegram_chat_id,
                text=_format_opportunity_message(opp, idx),
                reply_markup=_build_opportunity_keyboard(opp["id"]),
            )
            sent_ids.append(opp["id"])
        mark_opportunities_notified(sent_ids)
        office_state.set_worker_status(
            "exec_assistant",
            "WAITING_APPROVAL",
            f"Waiting CEO decision on {len(sent_ids)} opportunities",
            items_delta=len(sent_ids),
        )
        return len(sent_ids)
    except Exception as exc:
        office_state.set_worker_status("exec_assistant", "ERROR", "Telegram digest failed", last_error=str(exc))
        logger.exception("[ExecAssistant] Failed sending digest")
        return 0


async def cmd_topik(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    topics = list_custom_topics(active_only=False)
    if not topics:
        await update.message.reply_text("Belum ada Focus Topic. Tambah lewat /riset <topik>.")
        return
    lines = ["Daftar Focus Topics:"]
    for t in topics:
        lines.append(f"- [{t['status']}] {t['topic']} ({', '.join(t.get('queries', [])[:3])})")
    await update.message.reply_text("\n".join(lines))


async def cmd_riset(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    topic = " ".join(context.args or []).strip()
    if not topic:
        await update.message.reply_text("Gunakan format: /riset <topik>\nContoh: /riset aplikasi pendidikan anak SD")
        return

    await update.message.reply_text(f"Menyiapkan riset topik: '{topic}'...")

    def _run_job() -> tuple[int, int]:
        queries = expand_topic_keywords(topic)
        row = create_custom_topic(topic, queries)
        row["queries"] = queries
        inserted = run_focus_topics_ingest(row)
        run_clustering_batch(batch_size=20)
        run_supplier_check_batch(limit=10)
        scored = run_scoring_batch(limit=10)
        return inserted, scored

    inserted, scored = await asyncio.to_thread(_run_job)
    await update.message.reply_text(
        f"Riset '{topic}' selesai.\n"
        f"Sinyal baru masuk: {inserted} | Peluang baru diskor: {scored}.\n"
        f"Ketik /top atau buka Dashboard Virtual Office untuk review."
    )


async def cmd_konten(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    assets = list_content_assets(status="DRAFT", limit=5)
    if not assets:
        await update.message.reply_text("Belum ada draf konten menunggu review.")
        return
    for a in assets:
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("Approve", callback_data=f"asset:APPROVED:{a['id']}"),
                    InlineKeyboardButton("Skip", callback_data=f"asset:SKIPPED:{a['id']}"),
                ]
            ]
        )
        link_line = f"\nURL asli: {a['target_url']}" if a.get("target_url") else ""
        text = f"[#{a['id']} · {a['channel'].upper()} · {a['language']}] {a['title']}{link_line}\n\n{a['body_markdown']}"
        await update.message.reply_text(text[:3900], reply_markup=kb)


async def cmd_trojan(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    lang = "EN" if (context.args and context.args[0].upper() == "EN") else "ID"
    await update.message.reply_text(f"Alya sedang menyusun draf Trojan Horse ({lang}) dari data aktual SQLite...")
    asset = await asyncio.to_thread(generate_trojan_horse, lang)
    if not asset:
        await update.message.reply_text("Gagal membuat draf Trojan Horse (cek API key LLM / cooldown).")
        return
    kb = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("Approve", callback_data=f"asset:APPROVED:{asset['id']}"),
                InlineKeyboardButton("Skip", callback_data=f"asset:SKIPPED:{asset['id']}"),
            ]
        ]
    )
    await update.message.reply_text(f"{asset['title']}\n\n{asset['body_markdown']}"[:3900], reply_markup=kb)


async def cmd_token(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    status = check_threads_token_expiry()
    await update.message.reply_text(status["message"])


async def cmd_publish(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    await update.message.reply_text("Bagas sedang memproses antrean Threads APPROVED...")
    res = await asyncio.to_thread(publish_approved_threads, 1)
    if res.get("published", 0) > 0:
        await update.message.reply_text(f"Berhasil publish {res['published']} post Threads! ID: {', '.join(res.get('post_ids', []))}")
    else:
        detail = res.get("reason") or "; ".join(res.get("errors", [])) or "Tidak ada post dipublikasikan."
        await update.message.reply_text(f"Info publish: {detail}")


def build_telegram_app() -> Application | None:
    if not settings.telegram_bot_token:
        logger.warning("[ExecAssistant] TELEGRAM_BOT_TOKEN not set; Telegram bot disabled.")
        return None
    app = ApplicationBuilder().token(settings.telegram_bot_token).build()
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("top", cmd_top))
    app.add_handler(CommandHandler("topik", cmd_topik))
    app.add_handler(CommandHandler("riset", cmd_riset))
    app.add_handler(CommandHandler("konten", cmd_konten))
    app.add_handler(CommandHandler("trojan", cmd_trojan))
    app.add_handler(CommandHandler("token", cmd_token))
    app.add_handler(CommandHandler("publish", cmd_publish))
    app.add_handler(CallbackQueryHandler(handle_decision_callback, pattern=r"^decision:"))
    app.add_handler(CallbackQueryHandler(handle_asset_callback, pattern=r"^asset:"))
    return app
