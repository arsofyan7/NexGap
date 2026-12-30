import logging
import xml.etree.ElementTree as ET
from typing import Any

import httpx

from src.config import settings
from src.db import compute_content_hash, insert_raw_signals_batch, log_audit_event
from src.ingest.rate_limiter import RateLimitCooldownError, polite_get
from src.state import office_state

logger = logging.getLogger(__name__)

HEADERS = {"User-Agent": "NexGap/1.0 (Opportunity Research; +https://github.com/nexgap)"}


def matches_pain_keywords(text: str) -> list[str]:
    lowered = text.lower()
    all_kw = settings.pain_keywords_id + settings.pain_keywords_en
    return [kw for kw in all_kw if kw in lowered]


def fetch_reddit(client: httpx.Client) -> list[dict[str, Any]]:
    collected: list[dict[str, Any]] = []
    for sub in settings.subreddits:
        try:
            url = f"https://www.reddit.com/r/{sub}/new.json?limit=25"
            resp = polite_get(client, "reddit", url, headers=HEADERS, timeout=15.0)
            if resp.status_code in (403, 429):
                logger.warning("[SocialScout] Reddit r/%s rate limited (%s)", sub, resp.status_code)
                break
            resp.raise_for_status()
            children = resp.json().get("data", {}).get("children", [])
            region = "ID" if sub.lower() == "indonesia" else "GLOBAL"

            for c in children:
                post = c.get("data", {})
                title = post.get("title", "")
                selftext = post.get("selftext", "")
                combined = f"{title}\n{selftext}"
                matched = matches_pain_keywords(combined)
                if not matched:
                    continue

                permalink = post.get("permalink", "")
                canonical_url = f"https://www.reddit.com{permalink}" if permalink else post.get("url", "")
                collected.append(
                    {
                        "source": "reddit",
                        "region": region,
                        "track": "PULL",
                        "title": title,
                        "summary": selftext[:1500],
                        "url": canonical_url,
                        "content_hash": compute_content_hash("reddit", canonical_url or post.get("id", title)),
                        "metadata": {
                            "subreddit": sub,
                            "score": post.get("score", 0),
                            "num_comments": post.get("num_comments", 0),
                            "matched_keywords": matched,
                        },
                    }
                )
        except Exception as exc:
            logger.warning("[SocialScout] Reddit r/%s error: %s", sub, exc)
    return collected


def fetch_hacker_news(client: httpx.Client) -> list[dict[str, Any]]:
    collected: list[dict[str, Any]] = []
    for q in settings.hn_queries:
        try:
            resp = polite_get(
                client,
                "hn",
                "https://hn.algolia.com/api/v1/search_by_date",
                params={"query": q, "tags": "story", "hitsPerPage": 20},
                headers=HEADERS,
                timeout=15.0,
            )
            resp.raise_for_status()
            hits = resp.json().get("hits", [])
            for h in hits:
                title = h.get("title") or ""
                story_text = h.get("story_text") or ""
                if not title:
                    continue
                object_id = str(h.get("objectID") or title)
                hn_url = f"https://news.ycombinator.com/item?id={object_id}"
                collected.append(
                    {
                        "source": "hn",
                        "region": "GLOBAL",
                        "track": "PULL",
                        "title": title,
                        "summary": story_text[:1500],
                        "url": h.get("url") or hn_url,
                        "content_hash": compute_content_hash("hn", object_id),
                        "metadata": {
                            "points": h.get("points", 0),
                            "num_comments": h.get("num_comments", 0),
                            "query": q,
                            "hn_discussion": hn_url,
                        },
                    }
                )
        except Exception as exc:
            logger.warning("[SocialScout] HN query '%s' error: %s", q, exc)
    return collected


def fetch_github_issues(client: httpx.Client) -> list[dict[str, Any]]:
    collected: list[dict[str, Any]] = []
    gh_headers = {**HEADERS, "Accept": "application/vnd.github+json"}
    if settings.github_token:
        gh_headers["Authorization"] = f"Bearer {settings.github_token}"

    for q in settings.github_queries:
        try:
            resp = polite_get(
                client,
                "github",
                "https://api.github.com/search/issues",
                params={"q": q, "sort": "reactions", "order": "desc", "per_page": 15},
                headers=gh_headers,
                timeout=15.0,
            )
            if resp.status_code == 403 or resp.status_code == 429:
                logger.warning("[SocialScout] GitHub rate limited (%s)", resp.status_code)
                break
            resp.raise_for_status()
            items = resp.json().get("items", [])
            for item in items:
                title = item.get("title") or ""
                body = item.get("body") or ""
                html_url = item.get("html_url") or ""
                if not title or not html_url:
                    continue
                collected.append(
                    {
                        "source": "github",
                        "region": "GLOBAL",
                        "track": "PULL",
                        "title": title,
                        "summary": body[:1500],
                        "url": html_url,
                        "content_hash": compute_content_hash("github", html_url),
                        "metadata": {
                            "comments": item.get("comments", 0),
                            "reactions": item.get("reactions", {}).get("total_count", 0),
                        },
                    }
                )
        except Exception as exc:
            logger.warning("[SocialScout] GitHub query '%s' error: %s", q, exc)
    return collected


def fetch_youtube(client: httpx.Client) -> list[dict[str, Any]]:
    if not settings.youtube_api_key:
        return []
    collected: list[dict[str, Any]] = []
    queries = ["review kekurangan", "too expensive alternative"]
    for q in queries:
        try:
            search_resp = polite_get(
                client,
                "youtube",
                "https://www.googleapis.com/youtube/v3/search",
                params={
                    "part": "snippet",
                    "q": q,
                    "type": "video",
                    "maxResults": 5,
                    "order": "date",
                    "key": settings.youtube_api_key,
                },
                timeout=15.0,
            )
            if search_resp.status_code in (403, 429):
                logger.warning("[SocialScout] YouTube API quota/rate limit (%s)", search_resp.status_code)
                break
            search_resp.raise_for_status()
            for item in search_resp.json().get("items", []):
                vid = item.get("id", {}).get("videoId")
                if not vid:
                    continue
                comm_resp = polite_get(
                    client,
                    "youtube",
                    "https://www.googleapis.com/youtube/v3/commentThreads",
                    params={
                        "part": "snippet",
                        "videoId": vid,
                        "maxResults": 15,
                        "order": "relevance",
                        "key": settings.youtube_api_key,
                    },
                    timeout=15.0,
                )
                if comm_resp.status_code != 200:
                    continue
                for c in comm_resp.json().get("items", []):
                    top = c.get("snippet", {}).get("topLevelComment", {})
                    cid = top.get("id") or ""
                    text = top.get("snippet", {}).get("textOriginal") or ""
                    matched = matches_pain_keywords(text)
                    if not matched or not cid:
                        continue
                    collected.append(
                        {
                            "source": "youtube",
                            "region": "ID" if "kekurangan" in q else "GLOBAL",
                            "track": "PULL",
                            "title": text[:160],
                            "summary": text[:1500],
                            "url": f"https://www.youtube.com/watch?v={vid}&lc={cid}",
                            "content_hash": compute_content_hash("youtube", cid),
                            "metadata": {
                                "video_id": vid,
                                "like_count": top.get("snippet", {}).get("likeCount", 0),
                                "matched_keywords": matched,
                            },
                        }
                    )
        except Exception as exc:
            logger.warning("[SocialScout] YouTube query '%s' error: %s", q, exc)
    return collected


def fetch_threads(client: httpx.Client) -> list[dict[str, Any]]:
    if not settings.threads_access_token:
        return []
    collected: list[dict[str, Any]] = []
    for kw in ["susah cari", "looking for alternative"]:
        try:
            resp = polite_get(
                client,
                "threads",
                "https://graph.threads.net/v1.0/keyword_search",
                params={
                    "q": kw,
                    "fields": "id,text,permalink,timestamp",
                    "access_token": settings.threads_access_token,
                },
                timeout=15.0,
            )
            if resp.status_code in (400, 403, 429):
                logger.warning("[SocialScout] Threads API status %s", resp.status_code)
                break
            resp.raise_for_status()
            for post in resp.json().get("data", []):
                text = post.get("text") or ""
                pid = post.get("id") or ""
                if not text or not pid:
                    continue
                collected.append(
                    {
                        "source": "threads",
                        "region": "ID" if "susah" in kw else "GLOBAL",
                        "track": "PULL",
                        "title": text[:160],
                        "summary": text[:1500],
                        "url": post.get("permalink") or "",
                        "content_hash": compute_content_hash("threads", pid),
                        "metadata": {"query": kw, "timestamp": post.get("timestamp")},
                    }
                )
        except Exception as exc:
            logger.warning("[SocialScout] Threads query '%s' error: %s", kw, exc)
    return collected


def fetch_product_hunt(client: httpx.Client) -> list[dict[str, Any]]:
    collected: list[dict[str, Any]] = []
    try:
        resp = polite_get(client, "producthunt", "https://www.producthunt.com/feed", headers=HEADERS, timeout=15.0)
        resp.raise_for_status()
        root = ET.fromstring(resp.text)
        ns = {"atom": "http://www.w3.org/2005/Atom"}
        for entry in root.findall("atom:entry", ns)[:20]:
            title = (entry.findtext("atom:title", default="", namespaces=ns) or "").strip()
            link_el = entry.find("atom:link", ns)
            url = link_el.attrib.get("href", "") if link_el is not None else ""
            summary = (entry.findtext("atom:content", default="", namespaces=ns) or "").strip()
            if not title or not url:
                continue
            collected.append(
                {
                    "source": "producthunt",
                    "region": "GLOBAL",
                    "track": "PULL",
                    "title": title,
                    "summary": summary[:1500],
                    "url": url,
                    "content_hash": compute_content_hash("producthunt", url),
                    "metadata": {"feed": "daily"},
                }
            )
    except Exception as exc:
        logger.warning("[SocialScout] Product Hunt feed error: %s", exc)
    return collected


def fetch_stackexchange_devto(client: httpx.Client) -> list[dict[str, Any]]:
    collected: list[dict[str, Any]] = []
    # StackOverflow unanswered / high-score questions
    try:
        resp = polite_get(
            client,
            "stackoverflow",
            "https://api.stackexchange.com/2.3/questions",
            params={
                "order": "desc",
                "sort": "votes",
                "site": "stackoverflow",
                "pagesize": 15,
                "tagged": "automation;cli;monitoring",
            },
            headers=HEADERS,
            timeout=15.0,
        )
        if resp.status_code == 200:
            for q in resp.json().get("items", []):
                title = q.get("title") or ""
                link = q.get("link") or ""
                if not title or not link:
                    continue
                if not matches_pain_keywords(title):
                    continue
                collected.append(
                    {
                        "source": "stackoverflow",
                        "region": "GLOBAL",
                        "track": "PULL",
                        "title": title,
                        "summary": "",
                        "url": link,
                        "content_hash": compute_content_hash("stackoverflow", str(q.get("question_id", link))),
                        "metadata": {"score": q.get("score", 0), "view_count": q.get("view_count", 0)},
                    }
                )
    except Exception as exc:
        logger.warning("[SocialScout] StackExchange error: %s", exc)

    # Dev.to (Forem API)
    try:
        resp = polite_get(
            client,
            "devto",
            "https://dev.to/api/articles",
            params={"per_page": 20, "top": 7},
            headers=HEADERS,
            timeout=15.0,
        )
        if resp.status_code == 200:
            for art in resp.json():
                title = art.get("title") or ""
                desc = art.get("description") or ""
                url = art.get("url") or ""
                if not title or not url or not matches_pain_keywords(f"{title}\n{desc}"):
                    continue
                collected.append(
                    {
                        "source": "devto",
                        "region": "GLOBAL",
                        "track": "PULL",
                        "title": title,
                        "summary": desc[:1500],
                        "url": url,
                        "content_hash": compute_content_hash("devto", str(art.get("id", url))),
                        "metadata": {"reactions": art.get("positive_reactions_count", 0)},
                    }
                )
    except Exception as exc:
        logger.warning("[SocialScout] Dev.to error: %s", exc)

    return collected


def run_social_ingest() -> int:
    office_state.set_worker_status("social_scout", "WORKING", "Scanning social & community sources")
    all_items: list[dict[str, Any]] = []
    errors: list[str] = []

    try:
        with httpx.Client(follow_redirects=True) as client:
            for name, fn in (
                ("Reddit", fetch_reddit),
                ("Hacker News", fetch_hacker_news),
                ("GitHub", fetch_github_issues),
                ("YouTube", fetch_youtube),
                ("Threads", fetch_threads),
                ("Product Hunt", fetch_product_hunt),
                ("StackExchange/Dev.to", fetch_stackexchange_devto),
            ):
                try:
                    office_state.set_worker_status("social_scout", "WORKING", f"Scanning {name}")
                    all_items.extend(fn(client))
                except Exception as exc:
                    errors.append(f"{name}: {exc}")

        inserted = insert_raw_signals_batch(all_items)
        if errors and not all_items:
            office_state.set_worker_status("social_scout", "ERROR", "Social ingest failed", last_error="; ".join(errors))
        else:
            office_state.set_worker_status(
                "social_scout",
                "IDLE",
                f"Done ({inserted} new signals)",
                items_delta=inserted,
                last_error="; ".join(errors) if errors else None,
            )
        logger.info("[SocialScout] Collected=%d, Inserted=%d", len(all_items), inserted)
        log_audit_event(
            "social_scout",
            "INGEST",
            f"Social ingest: {inserted} new / {len(all_items)} collected",
            status="ERROR" if (errors and not all_items) else "OK",
            details={"collected": len(all_items), "inserted": inserted, "errors": errors[:5]},
        )
        return inserted
    except Exception as exc:
        office_state.set_worker_status("social_scout", "ERROR", "Unexpected ingest error", last_error=str(exc))
        logger.exception("[SocialScout] Unexpected failure")
        return 0
