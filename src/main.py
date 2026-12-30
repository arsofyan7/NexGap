import argparse
import asyncio
import logging
import os
import signal
from logging.handlers import RotatingFileHandler

import uvicorn
from apscheduler.schedulers.asyncio import AsyncIOScheduler

from src.analyzer.cluster import run_clustering_batch
from src.analyzer.scorer import run_scoring_batch
from src.analyzer.supplier_check import run_supplier_check_batch
from src.config import settings
from src.db import init_db, run_weekly_retention
from src.growth.content_director import generate_trojan_horse
from src.growth.distribution import publish_approved_threads, sync_threads_metrics
from src.ingest.papers import run_papers_ingest
from src.ingest.social import run_social_ingest
from src.ingest.tenders import run_tenders_ingest
from src.ingest.topics import run_focus_topics_ingest
from src.notifier.telegram_bot import build_telegram_app, send_daily_digest
from src.web.app import app as web_app, shutdown_event as web_shutdown_event

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
os.makedirs("data", exist_ok=True)
_file_handler = RotatingFileHandler("data/nexgap.log", maxBytes=2 * 1024 * 1024, backupCount=2, encoding="utf-8")
_file_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s"))
logging.getLogger().addHandler(_file_handler)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logger = logging.getLogger("nexgap.main")


def run_social_and_focus() -> None:
    run_social_ingest()
    run_focus_topics_ingest()


def run_analysis_cycle() -> None:
    run_clustering_batch(batch_size=20)
    run_supplier_check_batch(limit=10)
    run_scoring_batch(limit=10)


def run_retention_job() -> None:
    deleted = run_weekly_retention(days=settings.retention_days)
    logger.info("[Main] Weekly retention cleaned %d old raw_signals.", deleted)


async def run_once() -> None:
    init_db()
    logger.info("[Main] Running single NexGap pipeline cycle...")
    run_social_and_focus()
    run_tenders_ingest()
    run_papers_ingest(include_openalex=True, include_arxiv=True, include_s2_crossref=True)
    run_analysis_cycle()
    tg_app = build_telegram_app()
    if tg_app:
        async with tg_app:
            await send_daily_digest(tg_app)
    logger.info("[Main] Single cycle finished.")


async def run_service() -> None:
    init_db()
    tg_app = build_telegram_app()

    scheduler = AsyncIOScheduler(timezone="Asia/Jakarta")
    scheduler.add_job(run_social_and_focus, "interval", hours=settings.ingest_social_hours, id="ingest_social")
    scheduler.add_job(run_tenders_ingest, "interval", hours=settings.ingest_tenders_hours, id="ingest_tenders")
    scheduler.add_job(
        lambda: run_papers_ingest(include_openalex=False, include_arxiv=True, include_s2_crossref=False),
        "interval",
        hours=settings.ingest_arxiv_hours,
        id="ingest_arxiv",
    )
    scheduler.add_job(
        lambda: run_papers_ingest(include_openalex=True, include_arxiv=False, include_s2_crossref=True),
        "interval",
        hours=settings.ingest_openalex_hours,
        id="ingest_openalex_s2",
    )
    scheduler.add_job(run_analysis_cycle, "interval", hours=settings.analyze_hours, id="analyze_cycle")
    scheduler.add_job(run_retention_job, "cron", day_of_week="sun", hour=3, minute=0, id="weekly_retention")
    scheduler.add_job(
        lambda: generate_trojan_horse("ID"),
        "cron",
        day_of_week="mon",
        hour=9,
        minute=0,
        id="weekly_trojan_horse",
    )
    scheduler.add_job(
        lambda: publish_approved_threads(max_posts=1),
        "interval",
        hours=settings.threads_publish_hours,
        id="publish_approved_threads",
    )
    scheduler.add_job(
        sync_threads_metrics,
        "cron",
        hour=22,
        minute=0,
        id="sync_threads_metrics",
    )

    if tg_app:
        scheduler.add_job(
            send_daily_digest,
            "cron",
            hour=settings.digest_hour_wib,
            minute=0,
            args=[tg_app],
            id="daily_digest",
        )

    scheduler.start()
    logger.info("[Main] NexGap Milestone 1 scheduler started.")

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    if tg_app:
        await tg_app.initialize()
        await tg_app.start()
        if tg_app.updater:
            await tg_app.updater.start_polling(drop_pending_updates=True)
        logger.info("[Main] Telegram bot long polling started.")

    uv_config = uvicorn.Config(
        web_app,
        host="0.0.0.0",
        port=settings.web_port,
        log_level="warning",
        access_log=False,
    )
    uv_server = uvicorn.Server(uv_config)
    web_task = asyncio.create_task(uv_server.serve())
    logger.info("[Main] Virtual Office Web Dashboard listening on port %s", settings.web_port)

    try:
        await stop_event.wait()
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        web_shutdown_event.set()
        uv_server.should_exit = True
        await web_task
        scheduler.shutdown(wait=False)
        if tg_app:
            if tg_app.updater and tg_app.updater.running:
                await tg_app.updater.stop()
            await tg_app.stop()
            await tg_app.shutdown()
        logger.info("[Main] NexGap shut down gracefully.")


def main() -> None:
    parser = argparse.ArgumentParser(description="NexGap Opportunity & Supply Gap Engine")
    parser.add_argument("--run-once", action="store_true", help="Run one ingest + analyze + digest cycle and exit")
    args = parser.parse_args()

    if args.run_once:
        asyncio.run(run_once())
    else:
        asyncio.run(run_service())


if __name__ == "__main__":
    main()
