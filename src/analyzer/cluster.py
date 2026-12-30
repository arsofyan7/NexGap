import json
import logging
import xml.etree.ElementTree as ET
from typing import Any

import httpx

from src.config import settings
from src.db import (
    compute_content_hash,
    create_cluster_with_evidence,
    find_duplicate_cluster,
    get_matching_push_signals,
    get_new_raw_signals,
    get_recent_clusters_summary,
    insert_raw_signals_batch,
    log_audit_event,
    mark_raw_signals_status,
    merge_evidence_into_cluster,
    update_cluster_status,
)
from src.llm_router import LLMAllProvidersUnavailableError, llm_router
from src.state import office_state

logger = logging.getLogger(__name__)

CLUSTER_SYSTEM_PROMPT = """You are Product Strategist at NexGap, a product & market research AI office.
Given a batch of raw market/research signals (and a list of existing Problem Cards), group related signals into distinct Problem Cards (clusters).
Ignore spam, memes, or non-actionable noise.
IMPORTANT: If a group of signals describes the SAME underlying problem/opportunity as one of the existing_clusters, set "existing_cluster_id" to that cluster's integer id instead of creating a duplicate. Leave "existing_cluster_id" null only for genuinely NEW opportunities.

Return a JSON object with this exact shape:
{
  "clusters": [
    {
      "existing_cluster_id": null,
      "title": "Short clear problem/opportunity title",
      "product_type": "PHYSICAL | SOFTWARE | HYBRID",
      "signal_type": "DEMAND_NOW | FUTURE_TECH | CONVERGENCE",
      "market_scope": "LOCAL_ID | GLOBAL | ARBITRAGE",
      "target_user": "Who experiences this problem",
      "willingness_to_pay_signal": "Evidence of budget, B2B tender, or paid demand",
      "keywords_for_search": ["keyword1", "keyword2", "keyword3"],
      "signal_ids": [1, 2]
    }
  ],
  "ignored_signal_ids": [3]
}"""


def _targeted_research_lookup(keywords: list[str]) -> bool:
    """Query OpenAlex / arXiv directly using keywords_for_search when SQLite has no PUSH match."""
    query = " ".join(str(k).strip() for k in keywords[:3] if str(k).strip())
    if not query:
        return False

    headers = {"User-Agent": "NexGap/1.0 (Cross-Match; +https://github.com/nexgap)"}
    found_signals: list[dict[str, Any]] = []

    try:
        with httpx.Client(follow_redirects=True, timeout=12.0) as client:
            # 1. OpenAlex targeted search
            try:
                params: dict[str, Any] = {"search": query, "per-page": 3}
                if settings.openalex_email:
                    params["mailto"] = settings.openalex_email
                resp = client.get("https://api.openalex.org/works", params=params, headers=headers)
                if resp.status_code == 200:
                    for w in resp.json().get("results", []):
                        title = w.get("title") or ""
                        doi_or_id = w.get("doi") or w.get("id") or ""
                        if title and doi_or_id:
                            found_signals.append(
                                {
                                    "source": "openalex",
                                    "region": "GLOBAL",
                                    "track": "PUSH",
                                    "title": title,
                                    "summary": f"Targeted cross-match for: {query}",
                                    "url": doi_or_id,
                                    "content_hash": compute_content_hash("openalex", doi_or_id),
                                    "metadata": {"query": query, "cited_by_count": w.get("cited_by_count", 0)},
                                    "status": "CLUSTERED",
                                }
                            )
            except Exception as exc:
                logger.debug("[ProductStrategist] Targeted OpenAlex lookup error: %s", exc)

            # 2. arXiv fallback if OpenAlex returned nothing
            if not found_signals:
                try:
                    resp = client.get(
                        "http://export.arxiv.org/api/query",
                        params={"search_query": f"all:{query}", "start": 0, "max_results": 3},
                        headers=headers,
                    )
                    if resp.status_code == 200:
                        root = ET.fromstring(resp.text)
                        ns = {"atom": "http://www.w3.org/2005/Atom"}
                        for entry in root.findall("atom:entry", ns):
                            title = (entry.findtext("atom:title", default="", namespaces=ns) or "").strip().replace("\n", " ")
                            arxiv_id = (entry.findtext("atom:id", default="", namespaces=ns) or "").strip()
                            summary = (entry.findtext("atom:summary", default="", namespaces=ns) or "").strip().replace("\n", " ")
                            if title and arxiv_id:
                                found_signals.append(
                                    {
                                        "source": "arxiv",
                                        "region": "GLOBAL",
                                        "track": "PUSH",
                                        "title": title,
                                        "summary": summary[:1000],
                                        "url": arxiv_id,
                                        "content_hash": compute_content_hash("arxiv", arxiv_id),
                                        "metadata": {"query": query},
                                        "status": "CLUSTERED",
                                    }
                                )
                except Exception as exc:
                    logger.debug("[ProductStrategist] Targeted arXiv lookup error: %s", exc)
    except Exception:
        return False

    if found_signals:
        insert_raw_signals_batch(found_signals)
        return True
    return False


def run_clustering_batch(batch_size: int = 20) -> int:
    signals = get_new_raw_signals(limit=batch_size)
    if not signals:
        office_state.set_worker_status("product_strategist", "IDLE", "No NEW signals to cluster")
        return 0

    office_state.set_worker_status("product_strategist", "WORKING", f"Clustering {len(signals)} raw signals")

    compact_items = [
        {
            "id": s["id"],
            "source": s["source"],
            "region": s["region"],
            "track": s["track"],
            "title": s["title"],
            "summary": (s.get("summary") or "")[:400],
        }
        for s in signals
    ]

    existing_clusters = get_recent_clusters_summary(limit=40)
    existing_by_id = {int(ec["id"]): ec for ec in existing_clusters}
    compact_existing = [
        {
            "id": ec["id"],
            "title": ec["title"],
            "product_type": ec["product_type"],
            "market_scope": ec["market_scope"],
            "keywords": ec["keywords"],
        }
        for ec in existing_clusters
    ]

    prompt = (
        "Analyze and cluster these raw signals into Problem Cards, reusing existing_cluster_id if the opportunity already exists:\n"
        + json.dumps({"existing_clusters": compact_existing, "signals": compact_items}, ensure_ascii=False)
    )

    try:
        result, provider = llm_router.generate_json(prompt, CLUSTER_SYSTEM_PROMPT)
    except LLMAllProvidersUnavailableError as exc:
        office_state.set_worker_status("product_strategist", "RATE_LIMIT", "Waiting LLM cooldown", last_error=str(exc))
        logger.warning("[ProductStrategist] %s", exc)
        return 0
    except Exception as exc:
        office_state.set_worker_status("product_strategist", "ERROR", "Clustering failed", last_error=str(exc))
        logger.exception("[ProductStrategist] Clustering error")
        return 0

    clusters: list[dict[str, Any]] = result.get("clusters") or []
    valid_ids = {s["id"] for s in signals}
    assigned_ids: set[int] = set()
    created_count = 0
    merged_count = 0
    skipped_archived = 0

    for c in clusters:
        c_ids = [int(i) for i in (c.get("signal_ids") or []) if int(i) in valid_ids]
        if not c_ids:
            continue

        # Deduplication Layer 1: LLM matched an existing_cluster_id
        matched_id: int | None = None
        matched_status: str | None = None
        raw_existing_id = c.get("existing_cluster_id")
        if raw_existing_id is not None:
            try:
                eid = int(raw_existing_id)
                if eid in existing_by_id:
                    matched_id = eid
                    matched_status = existing_by_id[eid]["status"]
            except (TypeError, ValueError):
                pass

        # Deduplication Layer 2: deterministic Python check against all existing clusters
        if matched_id is None:
            dup = find_duplicate_cluster(c)
            if dup:
                matched_id = int(dup["id"])
                matched_status = dup["status"]

        if matched_id is not None:
            if matched_status == "ARCHIVED":
                # Respect previously discarded opportunity; skip storing duplicate
                mark_raw_signals_status(c_ids, "IGNORED")
                skipped_archived += 1
            else:
                merge_evidence_into_cluster(matched_id, c_ids)
                merged_count += 1
            assigned_ids.update(c_ids)
            continue

        assigned_ids.update(c_ids)
        cluster_id = create_cluster_with_evidence(c, c_ids)
        existing_by_id[cluster_id] = {"id": cluster_id, "status": "CLUSTERED"}
        created_count += 1

        # Stage 3: Cross-match DEMAND_NOW with existing FUTURE_TECH signals in SQLite,
        # falling back to a targeted OpenAlex/arXiv query if none exist locally.
        if c.get("signal_type") == "DEMAND_NOW":
            kws = c.get("keywords_for_search") or []
            matches = get_matching_push_signals(kws, limit=3)
            if matches or _targeted_research_lookup(kws):
                update_cluster_status(cluster_id, "CLUSTERED", signal_type="CONVERGENCE")

    ignored_ids = [sid for sid in valid_ids if sid not in assigned_ids]
    if ignored_ids:
        mark_raw_signals_status(ignored_ids, "IGNORED")

    summary_msg = f"Created {created_count}, merged {merged_count} dup ({provider})"
    office_state.set_worker_status(
        "product_strategist",
        "IDLE",
        summary_msg,
        items_delta=created_count,
    )
    logger.info(
        "[ProductStrategist] Created=%d clusters, Merged=%d duplicates, SkippedArchived=%d, Ignored=%d signals via %s",
        created_count,
        merged_count,
        skipped_archived,
        len(ignored_ids),
        provider,
    )
    log_audit_event(
        "product_strategist",
        "CLUSTER",
        f"Clustered {len(signals)} signals -> {created_count} new, {merged_count} merged dup, {skipped_archived} archived-skip, {len(ignored_ids)} ignored via {provider}",
        status="OK",
        details={
            "batch": len(signals),
            "created": created_count,
            "merged": merged_count,
            "skipped_archived": skipped_archived,
            "ignored": len(ignored_ids),
            "provider": provider,
        },
    )
    return created_count
