import logging
import xml.etree.ElementTree as ET
from typing import Any

import httpx

from src.config import settings
from src.db import (
    compute_content_hash,
    insert_raw_signals_batch,
    list_custom_topics,
    log_audit_event,
    mark_custom_topic_run,
)
from src.ingest.rate_limiter import RateLimitCooldownError, polite_get
from src.llm_router import llm_router
from src.state import office_state

logger = logging.getLogger(__name__)

HEADERS = {"User-Agent": "NexGap/1.0 (Focus Topic Radar; +https://github.com/nexgap)"}


def expand_topic_keywords(topic: str) -> list[str]:
    """Generate 2 Indonesian + 3 English search queries for a custom topic."""
    clean = topic.strip()
    if not clean:
        return []

    system_prompt = (
        "You are a market & product research assistant. Given a product/niche topic "
        "(in Indonesian or English), generate concise search keywords for both local Indonesian "
        "forums/marketplaces and global English tech/research databases.\n"
        'Return strict JSON: {"queries": ["id query 1", "id query 2", "en query 1", "en query 2", "en query 3"]}'
    )
    try:
        res, _ = llm_router.generate_json(f"Topic: {clean}", system_prompt, max_retries=1)
        raw_q = [str(q).strip() for q in (res.get("queries") or []) if str(q).strip()]
        seen: list[str] = [clean]
        for q in raw_q:
            if q.lower() not in {s.lower() for s in seen}:
                seen.append(q)
        return seen[:5]
    except Exception as exc:
        logger.info("[FocusTopics] LLM keyword expansion skipped (%s); using direct topic.", exc)
        return [clean]


def _search_topic_sources(client: httpx.Client, topic_name: str, queries: list[str]) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    # Use up to 2 representative queries per cycle to stay polite on rate limits
    id_query = queries[0] if queries else topic_name
    en_query = queries[-1] if len(queries) > 1 else id_query

    # 1. Reddit global search
    for q, region in ((id_query, "ID"), (en_query, "GLOBAL")):
        if region == "GLOBAL" and en_query.lower() == id_query.lower():
            continue
        try:
            resp = polite_get(
                client,
                "reddit",
                "https://www.reddit.com/search.json",
                params={"q": q, "sort": "new", "limit": 10},
                headers=HEADERS,
                timeout=15.0,
            )
            if resp.status_code == 200:
                for c in resp.json().get("data", {}).get("children", []):
                    post = c.get("data", {})
                    title = post.get("title") or ""
                    if not title:
                        continue
                    permalink = post.get("permalink") or ""
                    url = f"https://www.reddit.com{permalink}" if permalink else (post.get("url") or "")
                    items.append(
                        {
                            "source": "reddit",
                            "region": region,
                            "track": "PULL",
                            "title": title,
                            "summary": (post.get("selftext") or "")[:1500],
                            "url": url,
                            "content_hash": compute_content_hash("reddit", url or post.get("id", title)),
                            "metadata": {"focus_topic": topic_name, "query": q, "score": post.get("score", 0)},
                        }
                    )
        except RateLimitCooldownError:
            break
        except Exception as exc:
            logger.warning("[FocusTopics] Reddit search '%s' error: %s", q, exc)

    # 2. Hacker News Algolia
    try:
        resp = polite_get(
            client,
            "hn",
            "https://hn.algolia.com/api/v1/search",
            params={"query": en_query, "tags": "story", "hitsPerPage": 10},
            headers=HEADERS,
            timeout=15.0,
        )
        if resp.status_code == 200:
            for h in resp.json().get("hits", []):
                title = h.get("title") or ""
                oid = str(h.get("objectID") or "")
                if not title or not oid:
                    continue
                items.append(
                    {
                        "source": "hn",
                        "region": "GLOBAL",
                        "track": "PULL",
                        "title": title,
                        "summary": (h.get("story_text") or "")[:1500],
                        "url": h.get("url") or f"https://news.ycombinator.com/item?id={oid}",
                        "content_hash": compute_content_hash("hn", oid),
                        "metadata": {"focus_topic": topic_name, "query": en_query, "points": h.get("points", 0)},
                    }
                )
    except RateLimitCooldownError:
        pass
    except Exception as exc:
        logger.warning("[FocusTopics] HN search '%s' error: %s", en_query, exc)

    # 3. GitHub Issues
    try:
        gh_headers = {**HEADERS, "Accept": "application/vnd.github+json"}
        if settings.github_token:
            gh_headers["Authorization"] = f"Bearer {settings.github_token}"
        resp = polite_get(
            client,
            "github",
            "https://api.github.com/search/issues",
            params={"q": f"{en_query} is:issue", "sort": "reactions", "per_page": 8},
            headers=gh_headers,
            timeout=15.0,
        )
        if resp.status_code == 200:
            for it in resp.json().get("items", []):
                title = it.get("title") or ""
                html_url = it.get("html_url") or ""
                if not title or not html_url:
                    continue
                items.append(
                    {
                        "source": "github",
                        "region": "GLOBAL",
                        "track": "PULL",
                        "title": title,
                        "summary": (it.get("body") or "")[:1500],
                        "url": html_url,
                        "content_hash": compute_content_hash("github", html_url),
                        "metadata": {"focus_topic": topic_name, "query": en_query},
                    }
                )
    except RateLimitCooldownError:
        pass
    except Exception as exc:
        logger.warning("[FocusTopics] GitHub search '%s' error: %s", en_query, exc)

    # 4. OpenAlex (Research Push)
    try:
        oa_params: dict[str, Any] = {"search": en_query, "per-page": 6}
        if settings.openalex_email:
            oa_params["mailto"] = settings.openalex_email
        resp = polite_get(client, "openalex", "https://api.openalex.org/works", params=oa_params, headers=HEADERS, timeout=15.0)
        if resp.status_code == 200:
            for w in resp.json().get("results", []):
                title = w.get("title") or ""
                doi_or_id = w.get("doi") or w.get("id") or ""
                if not title or not doi_or_id:
                    continue
                items.append(
                    {
                        "source": "openalex",
                        "region": "GLOBAL",
                        "track": "PUSH",
                        "title": title,
                        "summary": f"Focus research match for {topic_name}",
                        "url": doi_or_id,
                        "content_hash": compute_content_hash("openalex", doi_or_id),
                        "metadata": {"focus_topic": topic_name, "query": en_query, "cited_by_count": w.get("cited_by_count", 0)},
                    }
                )
    except RateLimitCooldownError:
        pass
    except Exception as exc:
        logger.warning("[FocusTopics] OpenAlex search '%s' error: %s", en_query, exc)

    # 5. arXiv (Research Push)
    try:
        resp = polite_get(
            client,
            "arxiv",
            "http://export.arxiv.org/api/query",
            params={"search_query": f"all:{en_query}", "start": 0, "max_results": 5},
            headers=HEADERS,
            timeout=15.0,
        )
        if resp.status_code == 200:
            root = ET.fromstring(resp.text)
            ns = {"atom": "http://www.w3.org/2005/Atom"}
            for entry in root.findall("atom:entry", ns):
                title = (entry.findtext("atom:title", default="", namespaces=ns) or "").strip().replace("\n", " ")
                arxiv_id = (entry.findtext("atom:id", default="", namespaces=ns) or "").strip()
                summary = (entry.findtext("atom:summary", default="", namespaces=ns) or "").strip().replace("\n", " ")
                if not title or not arxiv_id:
                    continue
                items.append(
                    {
                        "source": "arxiv",
                        "region": "GLOBAL",
                        "track": "PUSH",
                        "title": title,
                        "summary": summary[:1500],
                        "url": arxiv_id,
                        "content_hash": compute_content_hash("arxiv", arxiv_id),
                        "metadata": {"focus_topic": topic_name, "query": en_query},
                    }
                )
    except RateLimitCooldownError:
        pass
    except Exception as exc:
        logger.warning("[FocusTopics] arXiv search '%s' error: %s", en_query, exc)

    return items


def run_focus_topics_ingest(topic_row: dict[str, Any] | None = None) -> int:
    topics = [topic_row] if topic_row else list_custom_topics(active_only=True)
    if not topics:
        return 0

    total_inserted = 0
    office_state.set_worker_status("social_scout", "WORKING", f"Focus research ({len(topics)} topics)")

    try:
        with httpx.Client(follow_redirects=True) as client:
            for t in topics:
                office_state.set_worker_status("social_scout", "WORKING", f"Topic: {t['topic'][:24]}")
                queries = t.get("queries") or [t["topic"]]
                items = _search_topic_sources(client, t["topic"], queries)
                inserted = insert_raw_signals_batch(items)
                total_inserted += inserted
                mark_custom_topic_run(t["id"])

        office_state.set_worker_status(
            "social_scout",
            "IDLE",
            f"Focus done ({total_inserted} signals)",
            items_delta=total_inserted,
        )
        log_audit_event(
            "social_scout",
            "INGEST",
            f"Focus topics research done ({len(topics)} topics, {total_inserted} new signals)",
            status="OK",
            details={"topics": [t["topic"] for t in topics], "inserted": total_inserted},
        )
        return total_inserted
    except Exception as exc:
        office_state.set_worker_status("social_scout", "ERROR", "Focus topic ingest failed", last_error=str(exc))
        log_audit_event(
            "social_scout",
            "INGEST",
            "Focus topic ingest failed",
            status="ERROR",
            details={"error": str(exc)},
        )
        logger.exception("[FocusTopics] Unexpected failure")
        return total_inserted
