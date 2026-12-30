import json
import logging
import re
from datetime import datetime, timezone
from typing import Any

import httpx

from src.config import settings
from src.db import (
    count_today_content_assets,
    get_conn,
    get_existing_sniper_urls,
    get_opportunity_detail,
    insert_content_assets_batch,
    list_approved_threads_assets,
    list_published_threads_with_id,
    log_audit_event,
    mark_content_asset_published,
    update_content_asset_metrics,
)
from src.ingest.rate_limiter import polite_get, polite_post
from src.llm_router import LLMAllProvidersUnavailableError, llm_router
from src.state import office_state

logger = logging.getLogger(__name__)

# Conservative daily caps to protect brand credibility & accounts
DAILY_THREADS_CAP = 2
DAILY_SNIPER_CAP = 3

ID_HINT_WORDS = re.compile(
    r"\b(yang|dan|di|ke|dari|untuk|dengan|tidak|nggak|gak|bisa|ada|cari|susah|mahal|belum|aplikasi|barang|rekomendasi|alternatif)\b",
    re.IGNORECASE,
)

SNIPER_SYSTEM_PROMPT = """You are Bagas, Distribution Specialist at NexGap.
Write ONE genuinely helpful, natural, non-spammy reply to a real post where someone expresses a pain point.
Rules:
1. Respond in the EXACT language requested (matching the original post).
2. Be empathetic and practical first (2-4 concise sentences). Never sound like a sales bot or ad.
3. Mention we're exploring/building a solution lightly only as a soft optional offer (no fake links, no pushy CTA).

Return strict JSON:
{
  "title": "Short internal label",
  "body_markdown": "The ready-to-copy reply text"
}"""


def detect_post_language(text: str, region: str = "GLOBAL") -> str:
    if (region or "").upper() == "ID":
        return "ID"
    matches = ID_HINT_WORDS.findall(text or "")
    return "ID" if len(matches) >= 2 else "EN"


def get_daily_cap_status() -> dict[str, int]:
    threads_pub = count_today_content_assets("threads", statuses=("PUBLISHED", "SCHEDULED"))
    sniper_today = count_today_content_assets("sniper_reply")
    return {
        "threads_published_today": threads_pub,
        "threads_cap": DAILY_THREADS_CAP,
        "sniper_drafted_today": sniper_today,
        "sniper_cap": DAILY_SNIPER_CAP,
        "sniper_remaining": max(0, DAILY_SNIPER_CAP - sniper_today),
    }


def _candidate_signals(opp_id: int | None, max_items: int) -> list[dict[str, Any]]:
    used_urls = get_existing_sniper_urls()
    candidates: list[dict[str, Any]] = []

    if opp_id is not None:
        detail = get_opportunity_detail(opp_id)
        if not detail:
            return []
        for ev in detail.get("evidence") or []:
            url = (ev.get("url") or "").strip()
            if url and url not in used_urls and ev.get("track") == "PULL":
                ev["opportunity_id"] = opp_id
                ev["opportunity_title"] = detail["title"]
                candidates.append(ev)
                if len(candidates) >= max_items:
                    break
        return candidates

    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT rs.*, o.id AS opportunity_id, pc.title AS opportunity_title
            FROM raw_signals rs
            JOIN cluster_evidence ce ON ce.raw_signal_id = rs.id
            JOIN problem_clusters pc ON pc.id = ce.cluster_id
            JOIN opportunities o ON o.cluster_id = pc.id
            WHERE rs.track = 'PULL'
              AND rs.url != ''
              AND o.user_decision IN ('SHORTLIST', 'SMOKE_TEST', 'LAUNCH', 'PENDING')
            ORDER BY o.score_total DESC, rs.id DESC
            LIMIT 25
            """
        ).fetchall()
    for r in rows:
        d = dict(r)
        if d["url"] not in used_urls:
            candidates.append(d)
            if len(candidates) >= max_items:
                break
    return candidates


def generate_sniper_drafts(opp_id: int | None = None, limit: int = 3) -> list[dict[str, Any]]:
    """Draft helpful Pain-Point Sniper replies respecting DAILY_SNIPER_CAP (manual copy-paste only)."""
    caps = get_daily_cap_status()
    allowed = min(limit, caps["sniper_remaining"])
    if allowed <= 0:
        office_state.set_worker_status(
            "distribution_specialist",
            "IDLE",
            f"Daily sniper cap reached ({caps['sniper_drafted_today']}/{DAILY_SNIPER_CAP})",
        )
        return []

    candidates = _candidate_signals(opp_id, allowed)
    if not candidates:
        office_state.set_worker_status("distribution_specialist", "IDLE", "No new complaint URLs for sniper drafts")
        return []

    office_state.set_worker_status("distribution_specialist", "WORKING", f"Drafting {len(candidates)} sniper replies")
    drafts: list[dict[str, Any]] = []

    for sig in candidates:
        combined = f"{sig.get('title', '')}\n{sig.get('summary', '')}"
        lang = detect_post_language(combined, sig.get("region", "GLOBAL"))
        prompt = json.dumps(
            {
                "language": lang,
                "source": sig.get("source"),
                "original_title": sig.get("title"),
                "original_excerpt": (sig.get("summary") or "")[:400],
                "related_opportunity": sig.get("opportunity_title", ""),
            },
            ensure_ascii=False,
        )
        try:
            res, _provider = llm_router.generate_json(prompt, SNIPER_SYSTEM_PROMPT, max_retries=1)
            body = str(res.get("body_markdown") or "").strip()
            if not body:
                continue
            drafts.append(
                {
                    "opportunity_id": sig.get("opportunity_id"),
                    "asset_type": "SNIPER_REPLY",
                    "channel": "sniper_reply",
                    "language": lang,
                    "title": str(res.get("title") or f"Reply ({sig.get('source')}): {sig.get('title', '')[:60]}").strip(),
                    "body_markdown": body,
                    "target_url": sig.get("url") or "",
                    "status": "DRAFT",
                }
            )
        except LLMAllProvidersUnavailableError as exc:
            office_state.set_worker_status("distribution_specialist", "RATE_LIMIT", "Waiting LLM cooldown", last_error=str(exc))
            logger.warning("[DistributionSpecialist] %s", exc)
            break
        except Exception as exc:
            logger.warning("[DistributionSpecialist] Sniper draft error for %s: %s", sig.get("url"), exc)

    if drafts:
        ids = insert_content_assets_batch(drafts)
        for d, did in zip(drafts, ids):
            d["id"] = did
        office_state.set_worker_status(
            "distribution_specialist",
            "WAITING_APPROVAL",
            f"{len(drafts)} sniper drafts ready",
            items_delta=len(drafts),
        )
        log_audit_event(
            "distribution_specialist",
            "GROWTH",
            f"Created {len(drafts)} Pain-Point Sniper drafts",
            status="OK",
            details={"count": len(drafts), "opportunity_id": opp_id},
        )
    else:
        office_state.set_worker_status("distribution_specialist", "IDLE", "No sniper drafts generated")

    return drafts


def check_threads_token_expiry() -> dict[str, Any]:
    """Monitor 60-day lifetime of Meta Threads long-lived access token (warn at <= 7 days)."""
    if not settings.threads_access_token or not settings.threads_user_id:
        return {
            "configured": False,
            "days_left": None,
            "warning": False,
            "message": "THREADS_ACCESS_TOKEN atau THREADS_USER_ID belum diisi di .env.",
        }
    issued_raw = (settings.threads_token_issued_at or "").strip()
    if not issued_raw:
        return {
            "configured": True,
            "days_left": None,
            "warning": False,
            "message": "Token terpasang (isi THREADS_TOKEN_ISSUED_AT=YYYY-MM-DD untuk pengingat H-7).",
        }
    try:
        issued = datetime.strptime(issued_raw, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except ValueError:
        return {
            "configured": True,
            "days_left": None,
            "warning": True,
            "message": f"Format THREADS_TOKEN_ISSUED_AT tidak valid: '{issued_raw}' (gunakan YYYY-MM-DD).",
        }
    age_days = (datetime.now(timezone.utc) - issued).days
    days_left = 60 - age_days
    warning = days_left <= 7
    msg = (
        f"PERINGATAN: Token Meta Threads sisa {days_left} hari! Segera refresh token."
        if warning
        else f"Token Meta Threads aktif (sisa {days_left} hari dari 60 hari)."
    )
    return {
        "configured": True,
        "days_left": days_left,
        "warning": warning,
        "message": msg,
    }


def _split_threads_parts(text: str, max_len: int = 490) -> list[str]:
    """Split a long thread draft into Meta Threads-compatible chunks (<= 500 chars)."""
    paragraphs = [p.strip() for p in re.split(r"\n\s*\n", text.strip()) if p.strip()]
    parts: list[str] = []
    for p in paragraphs:
        if len(p) <= max_len:
            parts.append(p)
        else:
            for i in range(0, len(p), max_len):
                parts.append(p[i : i + max_len].strip())
    return parts[:5] if parts else []


def publish_approved_threads(max_posts: int = 1) -> dict[str, Any]:
    """Publish APPROVED Threads assets strictly within DAILY_THREADS_CAP (2/day)."""
    if not settings.threads_access_token or not settings.threads_user_id:
        return {"ok": False, "published": 0, "reason": "THREADS_ACCESS_TOKEN / THREADS_USER_ID belum dikonfigurasi."}

    caps = get_daily_cap_status()
    remaining = max(0, caps["threads_cap"] - caps["threads_published_today"])
    allowed = min(max_posts, remaining)
    if allowed <= 0:
        office_state.set_worker_status(
            "distribution_specialist",
            "IDLE",
            f"Daily Threads cap reached ({caps['threads_published_today']}/{DAILY_THREADS_CAP})",
        )
        return {"ok": True, "published": 0, "reason": "Daily Threads cap tercapai."}

    assets = list_approved_threads_assets(limit=allowed)
    if not assets:
        return {"ok": True, "published": 0, "reason": "Tidak ada aset Threads berstatus APPROVED."}

    office_state.set_worker_status("distribution_specialist", "WORKING", f"Publishing {len(assets)} Threads post(s)")
    published_ids: list[str] = []
    errors: list[str] = []
    base = f"https://graph.threads.net/v1.0/{settings.threads_user_id}"

    try:
        with httpx.Client(timeout=25.0) as client:
            for asset in assets:
                parts = _split_threads_parts(asset["body_markdown"])
                if not parts:
                    continue
                reply_to_id: str | None = None
                root_post_id: str | None = None
                try:
                    for part in parts:
                        create_payload: dict[str, Any] = {
                            "media_type": "TEXT",
                            "text": part,
                            "access_token": settings.threads_access_token,
                        }
                        if reply_to_id:
                            create_payload["reply_to_id"] = reply_to_id

                        r_create = polite_post(client, "threads", f"{base}/threads", data=create_payload)
                        r_create.raise_for_status()
                        creation_id = r_create.json().get("id")
                        if not creation_id:
                            raise ValueError(f"Missing creation_id: {r_create.text}")

                        r_pub = polite_post(
                            client,
                            "threads",
                            f"{base}/threads_publish",
                            data={"creation_id": creation_id, "access_token": settings.threads_access_token},
                        )
                        r_pub.raise_for_status()
                        post_id = str(r_pub.json().get("id") or "")
                        if not root_post_id:
                            root_post_id = post_id
                        reply_to_id = post_id

                    if root_post_id:
                        mark_content_asset_published(asset["id"], root_post_id)
                        published_ids.append(root_post_id)
                except Exception as exc:
                    errors.append(f"asset #{asset['id']}: {exc}")
                    logger.warning("[DistributionSpecialist] Threads publish failed for asset #%s: %s", asset["id"], exc)

        if errors and not published_ids:
            office_state.set_worker_status("distribution_specialist", "ERROR", "Threads publish failed", last_error="; ".join(errors))
            log_audit_event(
                "distribution_specialist",
                "GROWTH",
                f"Threads publish failed ({len(errors)} error)",
                status="ERROR",
                details={"errors": errors},
            )
        else:
            office_state.set_worker_status(
                "distribution_specialist",
                "IDLE",
                f"Published {len(published_ids)} Threads post(s)",
                items_delta=len(published_ids),
                last_error="; ".join(errors) if errors else None,
            )
            log_audit_event(
                "distribution_specialist",
                "GROWTH",
                f"Published {len(published_ids)} Threads post(s)",
                status="ERROR" if errors else "OK",
                details={"post_ids": published_ids, "errors": errors},
            )
        return {"ok": len(errors) == 0, "published": len(published_ids), "post_ids": published_ids, "errors": errors}
    except Exception as exc:
        office_state.set_worker_status("distribution_specialist", "ERROR", "Threads publish error", last_error=str(exc))
        return {"ok": False, "published": len(published_ids), "errors": [str(exc)]}


def sync_threads_metrics() -> dict[str, Any]:
    """Pull basic engagement insights (views, likes, replies, reposts) for published Threads posts."""
    if not settings.threads_access_token:
        return {"ok": False, "updated": 0, "reason": "THREADS_ACCESS_TOKEN belum dikonfigurasi."}

    posts = list_published_threads_with_id(limit=15)
    if not posts:
        return {"ok": True, "updated": 0, "reason": "Belum ada post Threads ber-ID eksternal."}

    office_state.set_worker_status("distribution_specialist", "WORKING", f"Syncing metrics ({len(posts)} posts)")
    updated = 0
    errors: list[str] = []

    with httpx.Client(timeout=20.0) as client:
        for p in posts:
            post_id = p["external_post_id"]
            try:
                resp = polite_get(
                    client,
                    "threads",
                    f"https://graph.threads.net/v1.0/{post_id}/insights",
                    params={
                        "metric": "views,likes,replies,reposts",
                        "access_token": settings.threads_access_token,
                    },
                )
                if resp.status_code != 200:
                    continue
                metrics: dict[str, int] = {}
                for row in resp.json().get("data", []):
                    name = row.get("name")
                    values = row.get("values") or []
                    if name and values:
                        metrics[name] = int(values[0].get("value", 0))
                if metrics:
                    update_content_asset_metrics(p["id"], metrics)
                    updated += 1
            except Exception as exc:
                errors.append(f"post {post_id}: {exc}")

    office_state.set_worker_status(
        "distribution_specialist",
        "IDLE",
        f"Synced metrics ({updated} posts)",
        last_error="; ".join(errors) if errors else None,
    )
    log_audit_event(
        "distribution_specialist",
        "GROWTH",
        f"Synced Threads metrics ({updated}/{len(posts)} posts)",
        status="ERROR" if errors and not updated else "OK",
        details={"updated": updated, "errors": errors},
    )
    return {"ok": len(errors) == 0, "updated": updated, "errors": errors}
