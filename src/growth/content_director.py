import json
import logging
from typing import Any

from src.db import (
    get_opportunity_detail,
    get_top_performing_hooks,
    get_trojan_horse_stats,
    insert_content_assets_batch,
    log_audit_event,
)
from src.llm_router import LLMAllProvidersUnavailableError, llm_router
from src.state import office_state

logger = logging.getLogger(__name__)


def resolve_language(market_scope: str | None) -> str:
    """LOCAL_ID / ARBITRAGE default to Indonesian; GLOBAL uses English."""
    scope = (market_scope or "").upper()
    if scope == "GLOBAL":
        return "EN"
    return "ID"


REPURPOSE_SYSTEM_PROMPT = """You are Alya, Content Director at NexGap (a One-Person Venture Studio).
Turn ONE verified Opportunity Brief + real market evidence into 5 sharp, non-generic content assets.
Avoid hype words and corporate clichés. Ground every claim strictly in the provided data.

Write ALL assets in the requested language:
- If language is "ID": natural, sharp Indonesian (keep common technical terms in English).
- If language is "EN": crisp, credible English.

Return strict JSON:
{
  "threads": "3-5 short connected posts (separated by blank lines) with a strong data hook and soft discussion/waitlist CTA (optional comment keyword 'GAP').",
  "linkedin": "Structured B2B/procurement insight post highlighting demand, supply gap, and practical angle.",
  "tiktok_script": "30-second spoken video script: [0-3s Hook], [3-20s Real Data & Gap], [20-30s Soft CTA].",
  "carousel": "5-6 slide outline (Slide 1 Hook -> Data -> Problem -> Supply Gap -> Solution Concept -> CTA).",
  "teaser": "Short community/WhatsApp/waitlist broadcast teaser (max 4 sentences)."
}"""

TROJAN_SYSTEM_PROMPT = """You are Alya, Content Director at NexGap.
Create ONE 'Trojan Horse' market intelligence post (Threads format, 3-5 short posts separated by blank lines) using ONLY the real database numbers provided below.
Do NOT invent statistics or claim products exist if not stated. Lead with curiosity & real market gaps, end with a soft comment-bait CTA ('GAP' / Telegram waitlist).
Write in Indonesian if language='ID', or English if language='EN'.

Return strict JSON:
{
  "title": "Short title for internal tracking",
  "body_markdown": "The ready-to-publish post text"
}"""


def generate_content_pack(opp_id: int) -> list[dict[str, Any]]:
    """Repurpose 1 opportunity into 5 ready-to-review DRAFT assets."""
    detail = get_opportunity_detail(opp_id)
    if not detail:
        return []

    lang = resolve_language(detail.get("market_scope"))
    office_state.set_worker_status("content_director", "WORKING", f"Creating 5 assets for #{opp_id} ({lang})")

    top_hooks = get_top_performing_hooks(limit=3)
    payload = {
        "language": lang,
        "top_performing_hooks_reference": top_hooks,
        "opportunity": {
            "title": detail["title"],
            "product_type": detail["product_type"],
            "signal_type": detail["signal_type"],
            "market_scope": detail["market_scope"],
            "target_user": detail["target_user"],
            "score_total": detail["score_total"],
            "recommended_action": detail["recommended_action"],
            "evidence_count": detail["evidence_count"],
            "brief": detail["brief_markdown"],
        },
        "evidence_samples": [
            {"source": e["source"], "region": e["region"], "title": e["title"]}
            for e in (detail.get("evidence") or [])[:5]
        ],
        "suppliers": [
            {"name": s["name"], "channel": s["channel"], "gap_status": s["gap_status"]}
            for s in (detail.get("suppliers") or [])[:4]
        ],
    }

    try:
        result, provider = llm_router.generate_json(
            "Generate 5 content assets from this verified opportunity:\n"
            + json.dumps(payload, ensure_ascii=False),
            REPURPOSE_SYSTEM_PROMPT,
        )
    except LLMAllProvidersUnavailableError as exc:
        office_state.set_worker_status("content_director", "RATE_LIMIT", "Waiting LLM cooldown", last_error=str(exc))
        logger.warning("[ContentDirector] %s", exc)
        return []
    except Exception as exc:
        office_state.set_worker_status("content_director", "ERROR", f"Content pack #{opp_id} failed", last_error=str(exc))
        logger.exception("[ContentDirector] Content pack generation failed")
        return []

    channel_titles = {
        "threads": f"Threads Utas — {detail['title']}",
        "linkedin": f"LinkedIn B2B — {detail['title']}",
        "tiktok_script": f"Video 30d Script — {detail['title']}",
        "carousel": f"Carousel Outline — {detail['title']}",
        "teaser": f"Teaser Broadcast — {detail['title']}",
    }

    assets: list[dict[str, Any]] = []
    for ch, label in channel_titles.items():
        body = str(result.get(ch) or "").strip()
        if not body:
            continue
        assets.append(
            {
                "opportunity_id": opp_id,
                "asset_type": "REPURPOSE",
                "channel": ch,
                "language": lang,
                "title": label,
                "body_markdown": body,
                "target_url": "",
                "status": "DRAFT",
            }
        )

    ids = insert_content_assets_batch(assets)
    for a, aid in zip(assets, ids):
        a["id"] = aid

    office_state.set_worker_status(
        "content_director",
        "WAITING_APPROVAL" if assets else "IDLE",
        f"Created {len(assets)} drafts ({provider})",
        items_delta=len(assets),
    )
    logger.info("[ContentDirector] Created %d drafts for opp #%s via %s", len(assets), opp_id, provider)
    log_audit_event(
        "content_director",
        "GROWTH",
        f"Created {len(assets)} content drafts for opp #{opp_id} ({lang}) via {provider}",
        status="OK",
        details={"opportunity_id": opp_id, "count": len(assets), "language": lang, "provider": provider},
    )
    return assets


def generate_trojan_horse(language: str = "ID") -> dict[str, Any] | None:
    """Create 1 weekly Trojan Horse data post grounded in real SQLite counts."""
    lang = "EN" if language.upper() == "EN" else "ID"
    stats = get_trojan_horse_stats()
    stats["top_performing_hooks_reference"] = get_top_performing_hooks(limit=3)
    office_state.set_worker_status("content_director", "WORKING", f"Drafting Trojan Horse ({lang})")

    try:
        result, provider = llm_router.generate_json(
            f"language={lang}\nActual database stats:\n" + json.dumps(stats, ensure_ascii=False),
            TROJAN_SYSTEM_PROMPT,
        )
        body = str(result.get("body_markdown") or "").strip()
        if not body:
            office_state.set_worker_status("content_director", "IDLE", "Empty Trojan Horse draft")
            return None

        asset = {
            "opportunity_id": None,
            "asset_type": "TROJAN_HORSE",
            "channel": "threads",
            "language": lang,
            "title": str(result.get("title") or "Trojan Horse Weekly Data Drop").strip(),
            "body_markdown": body,
            "target_url": "",
            "status": "DRAFT",
        }
        ids = insert_content_assets_batch([asset])
        asset["id"] = ids[0]
        office_state.set_worker_status(
            "content_director",
            "WAITING_APPROVAL",
            f"Trojan Horse draft ready ({provider})",
            items_delta=1,
        )
        log_audit_event(
            "content_director",
            "GROWTH",
            f"Trojan Horse draft ready ({lang}) via {provider}",
            status="OK",
            details={"asset_id": asset["id"], "language": lang, "provider": provider},
        )
        return asset
    except LLMAllProvidersUnavailableError as exc:
        office_state.set_worker_status("content_director", "RATE_LIMIT", "Waiting LLM cooldown", last_error=str(exc))
        logger.warning("[ContentDirector] %s", exc)
        return None
    except Exception as exc:
        office_state.set_worker_status("content_director", "ERROR", "Trojan Horse failed", last_error=str(exc))
        logger.exception("[ContentDirector] Trojan Horse generation error")
        return None
