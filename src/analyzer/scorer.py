import json
import logging
from typing import Any

from src.db import (
    get_cluster_evidence,
    get_clusters_by_status,
    get_matching_push_signals,
    get_opportunity_detail,
    get_supplier_matches,
    log_audit_event,
    save_opportunity,
    save_opportunity_deep_dive,
)
from src.llm_router import LLMAllProvidersUnavailableError, llm_router
from src.state import office_state

logger = logging.getLogger(__name__)

SCORER_SYSTEM_PROMPT = """You are Feasibility Lead at NexGap.
Evaluate a Problem Card with its supporting evidence and research papers.
Score each dimension from 0 to 100:
- score_demand (weight 30%): frequency of complaints, urgency, B2B/paid evidence
- score_supply_gap (weight 30%): lack of strong local/global suppliers or open-source alternatives
- score_feasibility (weight 25%): ease of building MVP (software) or sourcing/maklon/import (physical)
- score_research (weight 15%): maturity of supporting papers/patents/tech readiness

Return strict JSON:
{
  "score_demand": 80,
  "score_supply_gap": 75,
  "score_feasibility": 85,
  "score_research": 60,
  "recommended_action": "BUILD_MVP | MAKLON_OR_IMPORT | FORK_COMMERCIALIZE | WATCH_OR_SKIP",
  "brief_markdown": "Concise 4-6 bullet Opportunity Brief in Indonesian covering Problem, Target User, Solution/MVP, Supply Gap, and Next Step."
}"""

DEEP_DIVE_SYSTEM_PROMPT = """You are Feasibility Lead & Supply Chain Strategist at NexGap.
Produce a practical Deep-Dive MVP & Supplier Breakdown in Indonesian Markdown:
1. Ringkasan Peluang & Arsitektur MVP (Software / Hardware / Hybrid)
2. Estimasi Waktu Build & Modal Awal Ringan
3. Daftar Pertanyaan RFQ Supplier / Maklon atau Stack Teknis Utama
4. Risiko Utama & Cara Validasi Cepat (7 Hari)"""


def run_scoring_batch(limit: int = 10) -> int:
    clusters = get_clusters_by_status(status="RESEARCHED", limit=limit)
    if not clusters:
        clusters = get_clusters_by_status(status="CLUSTERED", limit=limit)
    if not clusters:
        office_state.set_worker_status("feasibility_lead", "IDLE", "No clusters waiting for scoring")
        return 0

    office_state.set_worker_status("feasibility_lead", "WORKING", f"Scoring {len(clusters)} clusters")
    scored = 0

    for cluster in clusters:
        evidence = get_cluster_evidence(cluster["id"])
        try:
            kws = json.loads(cluster.get("search_keywords") or "[]")
        except Exception:
            kws = []
        research_matches = get_matching_push_signals(kws, limit=3)
        suppliers = get_supplier_matches(cluster["id"])

        payload = {
            "cluster": {
                "title": cluster["title"],
                "product_type": cluster["product_type"],
                "signal_type": cluster["signal_type"],
                "market_scope": cluster["market_scope"],
                "target_user": cluster["target_user"],
                "willingness_to_pay_signal": cluster["willingness_to_pay_signal"],
                "evidence_count": cluster["evidence_count"],
            },
            "evidence": [
                {"source": e["source"], "region": e["region"], "title": e["title"], "url": e["url"]}
                for e in evidence[:6]
            ],
            "suppliers": [
                {
                    "name": s["name"],
                    "channel": s["channel"],
                    "gap_status": s["gap_status"],
                    "price_hint": s["price_hint"],
                }
                for s in suppliers[:5]
            ],
            "research_papers": [
                {"source": r["source"], "title": r["title"], "url": r["url"]}
                for r in research_matches
            ],
        }

        try:
            res, provider = llm_router.generate_json(
                "Score this opportunity:\n" + json.dumps(payload, ensure_ascii=False),
                SCORER_SYSTEM_PROMPT,
            )
            d = _clamp(res.get("score_demand", 50))
            sg = _clamp(res.get("score_supply_gap", 50))
            f = _clamp(res.get("score_feasibility", 50))
            r = _clamp(res.get("score_research", 40))
            total = round(0.30 * d + 0.30 * sg + 0.25 * f + 0.15 * r, 1)

            save_opportunity(
                {
                    "cluster_id": cluster["id"],
                    "score_total": total,
                    "score_demand": d,
                    "score_supply_gap": sg,
                    "score_feasibility": f,
                    "score_research": r,
                    "recommended_action": res.get("recommended_action", "WATCH_OR_SKIP"),
                    "brief_markdown": res.get("brief_markdown", ""),
                }
            )
            log_audit_event(
                "feasibility_lead",
                "SCORE",
                f"Scored cluster #{cluster['id']} ({cluster['title'][:50]}) = {total}/100 via {provider}",
                status="OK",
                details={"cluster_id": cluster["id"], "score_total": total, "demand": d, "gap": sg, "feasibility": f, "research": r, "provider": provider},
            )
            scored += 1
        except LLMAllProvidersUnavailableError as exc:
            office_state.set_worker_status("feasibility_lead", "RATE_LIMIT", "Waiting LLM cooldown", last_error=str(exc))
            logger.warning("[FeasibilityLead] %s", exc)
            return scored
        except Exception as exc:
            logger.warning("[FeasibilityLead] Failed scoring cluster %s: %s", cluster["id"], exc)

    office_state.set_worker_status(
        "feasibility_lead",
        "IDLE",
        f"Scored {scored} opportunities",
        items_delta=scored,
    )
    return scored


def generate_deep_dive(opp_id: int, force: bool = False) -> tuple[str, bool]:
    """Generate or return cached Bedah MVP breakdown. Returns (markdown, was_cached)."""
    detail = get_opportunity_detail(opp_id)
    if not detail:
        return "Opportunity tidak ditemukan.", False

    cached = (detail.get("deep_dive_markdown") or "").strip()
    if cached and not force:
        return cached, True

    office_state.set_worker_status("feasibility_lead", "WORKING", f"Deep-dive MVP #{opp_id}")
    try:
        prompt = json.dumps(
            {
                "title": detail["title"],
                "product_type": detail["product_type"],
                "market_scope": detail["market_scope"],
                "target_user": detail["target_user"],
                "score_total": detail["score_total"],
                "recommended_action": detail["recommended_action"],
                "brief": detail["brief_markdown"],
                "evidence_urls": [e["url"] for e in (detail.get("evidence") or [])[:5]],
            },
            ensure_ascii=False,
        )
        text, provider = llm_router.generate_text(prompt, DEEP_DIVE_SYSTEM_PROMPT)
        if text and text.strip():
            save_opportunity_deep_dive(opp_id, text.strip())
            log_audit_event(
                "feasibility_lead",
                "SCORE",
                f"Saved Bedah MVP #{opp_id} via {provider} ({'regen' if force else 'new'})",
                status="OK",
                details={"opportunity_id": opp_id, "provider": provider, "regenerated": force},
            )
        office_state.set_worker_status("feasibility_lead", "IDLE", f"Completed deep-dive #{opp_id}")
        return text, False
    except Exception as exc:
        office_state.set_worker_status("feasibility_lead", "ERROR", f"Deep-dive #{opp_id} failed", last_error=str(exc))
        return f"Gagal membuat bedah MVP: {exc}", False


def _clamp(val: Any) -> float:
    try:
        return max(0.0, min(100.0, float(val)))
    except (TypeError, ValueError):
        return 50.0
