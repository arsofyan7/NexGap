import logging
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from src.config import settings
from src.db import compute_content_hash, insert_raw_signals_batch, log_audit_event, upsert_topic_velocity_batch
from src.ingest.rate_limiter import polite_get
from src.state import office_state

logger = logging.getLogger(__name__)

HEADERS = {"User-Agent": "NexGap/1.0 (Research Radar; +https://github.com/nexgap)"}


def matches_applied_keywords(text: str) -> list[str]:
    lowered = text.lower()
    return [kw for kw in settings.applied_tech_keywords if kw in lowered]


def _reconstruct_abstract(inverted_index: dict[str, list[int]] | None) -> str:
    if not inverted_index:
        return ""
    words: dict[int, str] = {}
    for word, positions in inverted_index.items():
        for pos in positions:
            words[pos] = word
    if not words:
        return ""
    max_pos = max(words.keys())
    return " ".join(words.get(i, "") for i in range(max_pos + 1)).strip()


def fetch_openalex(client: httpx.Client) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    signals: list[dict[str, Any]] = []
    velocities: list[dict[str, Any]] = []

    now = datetime.now(timezone.utc)
    d90 = (now - timedelta(days=90)).strftime("%Y-%m-%d")
    d180 = (now - timedelta(days=180)).strftime("%Y-%m-%d")
    d91 = (now - timedelta(days=91)).strftime("%Y-%m-%d")

    for topic in settings.paper_topics:
        try:
            base_params: dict[str, Any] = {"search": topic, "per-page": 10}
            if settings.openalex_email:
                base_params["mailto"] = settings.openalex_email

            # Recent 90d works + count
            resp_recent = polite_get(
                client,
                "openalex",
                "https://api.openalex.org/works",
                params={**base_params, "filter": f"from_publication_date:{d90}"},
                headers=HEADERS,
                timeout=20.0,
            )
            resp_recent.raise_for_status()
            data_recent = resp_recent.json()
            count_recent = int(data_recent.get("meta", {}).get("count", 0))

            # Previous 90d count (only meta count needed -> per-page=1)
            resp_prev = polite_get(
                client,
                "openalex",
                "https://api.openalex.org/works",
                params={
                    "search": topic,
                    "per-page": 1,
                    "filter": f"from_publication_date:{d180},to_publication_date:{d91}",
                    **({"mailto": settings.openalex_email} if settings.openalex_email else {}),
                },
                headers=HEADERS,
                timeout=20.0,
            )
            resp_prev.raise_for_status()
            count_prev = int(resp_prev.json().get("meta", {}).get("count", 0))

            ratio = round(count_recent / max(count_prev, 1), 2)
            velocities.append(
                {
                    "keyword": topic,
                    "source": "openalex",
                    "window_90d_count": count_recent,
                    "prev_90d_count": count_prev,
                    "growth_ratio": ratio,
                }
            )

            for w in data_recent.get("results", []):
                title = w.get("title") or ""
                if not title:
                    continue
                abstract = _reconstruct_abstract(w.get("abstract_inverted_index"))
                matched = matches_applied_keywords(f"{title}\n{abstract}")
                doi_or_id = w.get("doi") or w.get("id") or title
                signals.append(
                    {
                        "source": "openalex",
                        "region": "GLOBAL",
                        "track": "PUSH",
                        "title": title,
                        "summary": abstract[:1500],
                        "url": w.get("doi") or w.get("id") or "",
                        "content_hash": compute_content_hash("openalex", doi_or_id),
                        "metadata": {
                            "topic": topic,
                            "topic_velocity": ratio,
                            "cited_by_count": w.get("cited_by_count", 0),
                            "publication_date": w.get("publication_date"),
                            "applied_keywords": matched,
                        },
                    }
                )
        except Exception as exc:
            logger.warning("[ResearchAnalyst] OpenAlex topic '%s' error: %s", topic, exc)

    return signals, velocities


def fetch_arxiv(client: httpx.Client) -> list[dict[str, Any]]:
    signals: list[dict[str, Any]] = []
    ns = {"atom": "http://www.w3.org/2005/Atom"}

    for topic in settings.paper_topics:
        try:
            resp = polite_get(
                client,
                "arxiv",
                "http://export.arxiv.org/api/query",
                params={
                    "search_query": f"all:{topic}",
                    "start": 0,
                    "max_results": 10,
                    "sortBy": "submittedDate",
                    "sortOrder": "descending",
                },
                headers=HEADERS,
                timeout=20.0,
            )
            resp.raise_for_status()
            root = ET.fromstring(resp.text)
            for entry in root.findall("atom:entry", ns):
                title = (entry.findtext("atom:title", default="", namespaces=ns) or "").strip().replace("\n", " ")
                summary = (entry.findtext("atom:summary", default="", namespaces=ns) or "").strip().replace("\n", " ")
                arxiv_id = (entry.findtext("atom:id", default="", namespaces=ns) or "").strip()
                published = (entry.findtext("atom:published", default="", namespaces=ns) or "").strip()
                if not title or not arxiv_id:
                    continue
                matched = matches_applied_keywords(f"{title}\n{summary}")
                if not matched:
                    continue
                signals.append(
                    {
                        "source": "arxiv",
                        "region": "GLOBAL",
                        "track": "PUSH",
                        "title": title,
                        "summary": summary[:1500],
                        "url": arxiv_id,
                        "content_hash": compute_content_hash("arxiv", arxiv_id),
                        "metadata": {
                            "topic": topic,
                            "published": published,
                            "applied_keywords": matched,
                        },
                    }
                )
        except Exception as exc:
            logger.warning("[ResearchAnalyst] arXiv topic '%s' error: %s", topic, exc)

    return signals


def fetch_semantic_scholar(client: httpx.Client) -> list[dict[str, Any]]:
    signals: list[dict[str, Any]] = []
    s2_headers = dict(HEADERS)
    if settings.semantic_scholar_api_key:
        s2_headers["x-api-key"] = settings.semantic_scholar_api_key

    for topic in settings.paper_topics[:3]:
        try:
            resp = polite_get(
                client,
                "semantic_scholar",
                "https://api.semanticscholar.org/graph/v1/paper/search",
                params={
                    "query": topic,
                    "limit": 8,
                    "fields": "title,abstract,url,year,citationCount,externalIds",
                },
                headers=s2_headers,
                timeout=15.0,
            )
            if resp.status_code == 429:
                logger.warning("[ResearchAnalyst] Semantic Scholar rate limited (429)")
                break
            resp.raise_for_status()
            for p in resp.json().get("data", []):
                title = p.get("title") or ""
                abstract = p.get("abstract") or ""
                if not title:
                    continue
                matched = matches_applied_keywords(f"{title}\n{abstract}")
                if not matched:
                    continue
                doi = (p.get("externalIds") or {}).get("DOI")
                canonical = doi or p.get("url") or p.get("paperId") or title
                signals.append(
                    {
                        "source": "semantic_scholar",
                        "region": "GLOBAL",
                        "track": "PUSH",
                        "title": title,
                        "summary": abstract[:1500],
                        "url": p.get("url") or (f"https://doi.org/{doi}" if doi else ""),
                        "content_hash": compute_content_hash("semantic_scholar", canonical),
                        "metadata": {
                            "topic": topic,
                            "year": p.get("year"),
                            "citation_count": p.get("citationCount", 0),
                            "applied_keywords": matched,
                        },
                    }
                )
        except Exception as exc:
            logger.warning("[ResearchAnalyst] Semantic Scholar '%s' error: %s", topic, exc)
    return signals


def fetch_crossref(client: httpx.Client) -> list[dict[str, Any]]:
    signals: list[dict[str, Any]] = []
    cr_headers = dict(HEADERS)
    if settings.openalex_email:
        cr_headers["User-Agent"] = f"NexGap/1.0 (mailto:{settings.openalex_email})"

    for topic in settings.paper_topics[:3]:
        try:
            resp = polite_get(
                client,
                "crossref",
                "https://api.crossref.org/works",
                params={"query": topic, "rows": 6, "sort": "published", "order": "desc"},
                headers=cr_headers,
                timeout=15.0,
            )
            resp.raise_for_status()
            for item in resp.json().get("message", {}).get("items", []):
                titles = item.get("title") or []
                title = titles[0] if titles else ""
                doi = item.get("DOI") or ""
                if not title or not doi:
                    continue
                abstract = (item.get("abstract") or "").replace("<jats:p>", "").replace("</jats:p>", "")
                matched = matches_applied_keywords(f"{title}\n{abstract}")
                if not matched:
                    continue
                signals.append(
                    {
                        "source": "crossref",
                        "region": "GLOBAL",
                        "track": "PUSH",
                        "title": title,
                        "summary": abstract[:1500],
                        "url": item.get("URL") or f"https://doi.org/{doi}",
                        "content_hash": compute_content_hash("crossref", doi),
                        "metadata": {
                            "topic": topic,
                            "doi": doi,
                            "is_referenced_by_count": item.get("is-referenced-by-count", 0),
                            "applied_keywords": matched,
                        },
                    }
                )
        except Exception as exc:
            logger.warning("[ResearchAnalyst] Crossref '%s' error: %s", topic, exc)
    return signals


def run_papers_ingest(
    include_openalex: bool = True,
    include_arxiv: bool = True,
    include_s2_crossref: bool = False,
) -> int:
    office_state.set_worker_status("research_analyst", "WORKING", "Scanning research papers")
    signals: list[dict[str, Any]] = []
    velocities: list[dict[str, Any]] = []
    errors: list[str] = []

    try:
        with httpx.Client(follow_redirects=True) as client:
            if include_openalex:
                try:
                    office_state.set_worker_status("research_analyst", "WORKING", "Scanning OpenAlex + Topic Velocity")
                    oa_signals, oa_vel = fetch_openalex(client)
                    signals.extend(oa_signals)
                    velocities.extend(oa_vel)
                except Exception as exc:
                    errors.append(f"OpenAlex: {exc}")

            if include_arxiv:
                try:
                    office_state.set_worker_status("research_analyst", "WORKING", "Scanning arXiv preprints")
                    signals.extend(fetch_arxiv(client))
                except Exception as exc:
                    errors.append(f"arXiv: {exc}")

            if include_s2_crossref:
                try:
                    office_state.set_worker_status("research_analyst", "WORKING", "Scanning Semantic Scholar & Crossref")
                    signals.extend(fetch_semantic_scholar(client))
                    signals.extend(fetch_crossref(client))
                except Exception as exc:
                    errors.append(f"S2/Crossref: {exc}")

        if velocities:
            upsert_topic_velocity_batch(velocities)
        inserted = insert_raw_signals_batch(signals)

        if errors and not signals:
            office_state.set_worker_status("research_analyst", "ERROR", "Research ingest failed", last_error="; ".join(errors))
        else:
            office_state.set_worker_status(
                "research_analyst",
                "IDLE",
                f"Done ({inserted} new papers)",
                items_delta=inserted,
                last_error="; ".join(errors) if errors else None,
            )
        logger.info("[ResearchAnalyst] Collected=%d, Inserted=%d, Velocities=%d", len(signals), inserted, len(velocities))
        log_audit_event(
            "research_analyst",
            "INGEST",
            f"Papers ingest: {inserted} new / {len(signals)} collected ({len(velocities)} velocities)",
            status="ERROR" if (errors and not signals) else "OK",
            details={"collected": len(signals), "inserted": inserted, "velocities": len(velocities), "errors": errors[:5]},
        )
        return inserted
    except Exception as exc:
        office_state.set_worker_status("research_analyst", "ERROR", "Unexpected research ingest error", last_error=str(exc))
        logger.exception("[ResearchAnalyst] Unexpected failure")
        return 0
