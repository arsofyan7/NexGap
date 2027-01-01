import json
import logging
import re
from typing import Any
from urllib.parse import urlparse

import httpx

from src.config import settings
from src.db import (
    get_clusters_by_status,
    get_conn,
    log_audit_event,
    replace_supplier_matches_batch,
    save_supplier_matches_batch,
    update_cluster_status,
)
from src.ingest.rate_limiter import polite_get, polite_post
from src.llm_router import LLMAllProvidersUnavailableError, llm_router
from src.state import office_state

logger = logging.getLogger(__name__)

HEADERS = {"User-Agent": "NexGap/1.0 (Supply Gap Checker; +https://github.com/nexgap)"}

EXCLUDED_WEB_DOMAINS = [
    "instagram.com",
    "facebook.com",
    "tiktok.com",
    "pinterest.com",
    "youtube.com",
    "twitter.com",
    "x.com",
    "linkedin.com",
]

COMPETITOR_SYSTEM_PROMPT = """You are Supply Chain & Competitor Analyst at NexGap.
Given raw search results (Tavily web snippets, GitHub repositories, and/or e-Katalog LKPP products) for a product/market opportunity, extract REAL competitors or suppliers and assess the supply gap.

Strict grounding rules:
1. ONLY include competitors/suppliers explicitly present in the provided sources. Do NOT invent companies, prices, or URLs.
2. Every item's "url" MUST match one of the provided URLs verbatim (or "" if missing).
3. If a result is just a noisy listicle/blog without identifying a real product/supplier, skip it.
4. For "price_hint", quote the price/pricing model only if stated in the source; otherwise use "Tidak disebutkan".
5. Write "verdict" and "notes" concisely in Indonesian.

Return strict JSON with this exact shape:
{
  "verdict": "1-2 kalimat ringkasan peta kompetitor/supplier dan celah pasar untuk CEO.",
  "competitors": [
    {
      "name": "Actual product, repo, or supplier name",
      "channel": "WEB | GITHUB | EKATALOG",
      "region": "ID | GLOBAL",
      "price_hint": "Price/model or Tidak disebutkan",
      "url": "Exact URL from input",
      "notes": "Posisi/kelebihan utama + celah yang bisa kita rebut (1 kalimat ringkas)."
    }
  ]
}"""


def _short_terms(phrase: str, max_words: int = 3) -> str:
    """Trim a long keyword phrase down to at most max_words meaningful tokens."""
    words = [w for w in re.findall(r"[A-Za-z0-9-]+", (phrase or "").strip()) if len(w) >= 2]
    return " ".join(words[:max_words])


def _build_github_queries(keywords: list[str], fallback_title: str) -> list[str]:
    """Build 1-2 short GitHub Search queries instead of one overly long AND query."""
    queries: list[str] = []
    for kw in keywords:
        short = _short_terms(str(kw), max_words=3)
        if short and short.lower() not in {q.lower() for q in queries}:
            queries.append(short)
        if len(queries) >= 2:
            break
    if not queries:
        fb = _short_terms(fallback_title, max_words=3)
        if fb:
            queries.append(fb)
    return queries


def _search_github_repos(client: httpx.Client, queries: list[str]) -> list[dict[str, Any]]:
    gh_headers = {**HEADERS, "Accept": "application/vnd.github+json"}
    if settings.github_token:
        gh_headers["Authorization"] = f"Bearer {settings.github_token}"

    by_name: dict[str, dict[str, Any]] = {}
    for q in queries:
        try:
            resp = polite_get(
                client,
                "github",
                "https://api.github.com/search/repositories",
                params={"q": q, "sort": "stars", "order": "desc", "per_page": 5},
                headers=gh_headers,
                timeout=15.0,
            )
            if resp.status_code in (403, 429):
                logger.warning("[SupplyChecker] GitHub search rate limited (%s)", resp.status_code)
                break
            resp.raise_for_status()
            for repo in resp.json().get("items", []):
                key = (repo.get("full_name") or repo.get("html_url") or "").lower()
                if key and key not in by_name:
                    by_name[key] = repo
        except Exception as exc:
            logger.warning("[SupplyChecker] GitHub search error for '%s': %s", q, exc)

    repos = list(by_name.values())
    repos.sort(key=lambda r: int(r.get("stargazers_count", 0)), reverse=True)
    return repos[:5]


def _search_tavily(
    client: httpx.Client,
    query_seed: str,
    product_type: str,
    market_scope: str,
) -> list[dict[str, Any]]:
    """Search web competitors/solutions/suppliers via Tavily API (1 basic credit/query, fail-soft)."""
    if not settings.tavily_api_key:
        return []

    short = _short_terms(query_seed, max_words=5)
    if not short:
        return []

    if product_type == "PHYSICAL":
        if market_scope in ("LOCAL_ID", "ARBITRAGE"):
            q = f"{short} supplier distributor Indonesia"
        else:
            q = f"{short} manufacturer supplier"
    else:
        q = f"{short} tool platform alternative"

    headers = {
        **HEADERS,
        "Authorization": f"Bearer {settings.tavily_api_key}",
        "Content-Type": "application/json",
    }
    payload = {
        "query": q,
        "search_depth": "basic",
        "max_results": 6,
        "include_answer": False,
        "exclude_domains": EXCLUDED_WEB_DOMAINS,
    }

    try:
        resp = polite_post(
            client,
            "tavily",
            "https://api.tavily.com/search",
            headers=headers,
            json=payload,
            timeout=15.0,
        )
        if resp.status_code in (401, 403, 429):
            logger.warning("[SupplyChecker] Tavily search returned HTTP %s for '%s'", resp.status_code, q)
            return []
        resp.raise_for_status()
        results = resp.json().get("results") or []
        cleaned: list[dict[str, Any]] = []
        for item in results:
            url = str(item.get("url") or "").strip()
            score = float(item.get("score") or 0.0)
            if not url or score < 0.40:
                continue
            cleaned.append(item)
        return cleaned[:5]
    except Exception as exc:
        logger.warning("[SupplyChecker] Tavily search error for '%s': %s", q, exc)
        return []


def _domain_of(url: str) -> str:
    try:
        netloc = urlparse(url).netloc.lower()
        return netloc[4:] if netloc.startswith("www.") else (netloc or "web")
    except Exception:
        return "web"


def _search_ekatalog_lkpp(client: httpx.Client, query: str) -> list[dict[str, Any]]:
    """Query public e-Katalog LKPP product search for local Indonesian physical suppliers (fail-soft)."""
    endpoints = [
        ("https://e-katalog.lkpp.go.id/api/v1/products", {"q": query, "limit": 5}),
        ("https://e-katalog.lkpp.go.id/id/search-produk", {"q": query, "format": "json"}),
    ]
    for url, params in endpoints:
        try:
            resp = polite_get(client, "ekatalog", url, params=params, headers=HEADERS, timeout=12.0)
            if resp.status_code != 200:
                continue
            ctype = resp.headers.get("content-type", "")
            if "json" not in ctype.lower():
                continue
            data = resp.json()
            items = data if isinstance(data, list) else (data.get("data") or data.get("products") or [])
            if items:
                return items[:5]
        except Exception as exc:
            logger.debug("[SupplyChecker] e-Katalog LKPP lookup error for '%s': %s", query, exc)
    return []


def _classify_gap(
    product_type: str,
    market_scope: str,
    repo_count: int,
    max_stars: int,
    ekatalog_count: int = 0,
    web_count: int = 0,
) -> str:
    if product_type == "PHYSICAL":
        if ekatalog_count == 0 and repo_count == 0 and web_count == 0:
            return "BLUE_OCEAN"
        if ekatalog_count == 0 and (repo_count > 0 or web_count > 0 or market_scope == "ARBITRAGE"):
            return "ARBITRAGE_READY"
        if ekatalog_count < 3:
            return "WEAK_SUPPLY"
        return "SATURATED"

    if repo_count == 0 and web_count == 0:
        return "BLUE_OCEAN"
    if market_scope in ("LOCAL_ID", "ARBITRAGE") and (max_stars >= 200 or web_count >= 3):
        return "ARBITRAGE_READY"
    if max_stars < 200 and web_count < 3:
        return "WEAK_SUPPLY"
    return "SATURATED"


def _synthesize_competitors_openrouter(
    cluster: dict[str, Any],
    tavily_items: list[dict[str, Any]],
    repos: list[dict[str, Any]],
    ekatalog_items: list[dict[str, Any]],
    gap_status: str,
) -> tuple[str | None, list[dict[str, Any]], str | None]:
    """Extract clean, grounded competitor analysis using OpenRouter (never Gemini quota)."""
    if not (tavily_items or repos or ekatalog_items):
        return None, [], None
    if not settings.openrouter_api_key:
        return None, [], None

    allowed_urls: set[str] = set()
    sources_payload: dict[str, Any] = {
        "opportunity": {
            "title": cluster.get("title"),
            "product_type": cluster.get("product_type"),
            "market_scope": cluster.get("market_scope"),
            "target_user": cluster.get("target_user"),
        },
        "web_results": [],
        "github_repos": [],
        "ekatalog_products": [],
    }
    for w in tavily_items[:5]:
        url = str(w.get("url") or "").strip()
        if url:
            allowed_urls.add(url)
        sources_payload["web_results"].append(
            {
                "title": str(w.get("title") or "")[:160],
                "url": url,
                "domain": _domain_of(url),
                "relevance": round(float(w.get("score") or 0.0), 2),
                "snippet": str(w.get("content") or "")[:500],
            }
        )
    for r in repos[:5]:
        url = str(r.get("html_url") or "").strip()
        if url:
            allowed_urls.add(url)
        sources_payload["github_repos"].append(
            {
                "name": r.get("full_name") or r.get("name"),
                "stars": int(r.get("stargazers_count", 0)),
                "url": url,
                "description": (r.get("description") or "")[:240],
            }
        )
    for it in ekatalog_items[:5]:
        url = str(it.get("url") or "https://e-katalog.lkpp.go.id").strip()
        if url:
            allowed_urls.add(url)
        sources_payload["ekatalog_products"].append(
            {
                "name": str(it.get("nama_produk") or it.get("name") or ""),
                "price": str(it.get("harga") or it.get("price") or ""),
                "vendor": str(it.get("penyedia") or it.get("vendor") or ""),
                "url": url,
            }
        )

    try:
        res, provider = llm_router.generate_json(
            "Extract real competitors/suppliers from these search results:\n"
            + json.dumps(sources_payload, ensure_ascii=False),
            COMPETITOR_SYSTEM_PROMPT,
            max_retries=1,
            preferred_providers=["openrouter-free"],
            only_preferred=True,
        )
    except LLMAllProvidersUnavailableError:
        return None, [], None
    except Exception as exc:
        logger.warning("[SupplyChecker] OpenRouter competitor extraction failed: %s", exc)
        return None, [], None

    verdict = str(res.get("verdict") or "").strip() or None
    extracted: list[dict[str, Any]] = []
    for item in (res.get("competitors") or [])[:6]:
        name = str(item.get("name") or "").strip()
        if not name:
            continue
        raw_url = str(item.get("url") or "").strip()
        # Strict anti-hallucination URL check
        safe_url = raw_url if raw_url in allowed_urls else ""
        ch = str(item.get("channel") or "WEB").upper()
        if ch not in ("WEB", "GITHUB", "EKATALOG"):
            ch = "WEB"
        reg = "ID" if str(item.get("region") or "").upper() == "ID" else "GLOBAL"
        extracted.append(
            {
                "name": name[:250],
                "region": reg,
                "channel": ch,
                "price_hint": str(item.get("price_hint") or "Tidak disebutkan")[:120],
                "url": safe_url,
                "gap_status": gap_status,
                "notes": str(item.get("notes") or "")[:400],
            }
        )
    return verdict, extracted, provider


def _evaluate_cluster(client: httpx.Client, cluster: dict[str, Any]) -> tuple[str, list[dict[str, Any]], dict[str, Any]]:
    try:
        kws = json.loads(cluster.get("search_keywords") or "[]")
    except Exception:
        kws = []
    if not isinstance(kws, list):
        kws = []

    ptype = cluster.get("product_type", "SOFTWARE")
    scope = cluster.get("market_scope", "GLOBAL")
    gh_queries = _build_github_queries(kws, cluster["title"])
    tavily_seed = " ".join(str(k) for k in kws[:2]).strip() or cluster["title"]
    ekatalog_query = _short_terms(str(kws[0]) if kws else cluster["title"], max_words=3)

    repos = _search_github_repos(client, gh_queries)
    tavily_items = _search_tavily(client, tavily_seed, ptype, scope)
    ekatalog_items = _search_ekatalog_lkpp(client, ekatalog_query) if ptype in ("PHYSICAL", "HYBRID") else []

    max_stars = max((int(r.get("stargazers_count", 0)) for r in repos), default=0)
    gap_status = _classify_gap(
        ptype,
        scope,
        len(repos),
        max_stars,
        ekatalog_count=len(ekatalog_items),
        web_count=len(tavily_items),
    )

    matches: list[dict[str, Any]] = []
    verdict, ai_competitors, llm_provider = _synthesize_competitors_openrouter(
        cluster, tavily_items, repos, ekatalog_items, gap_status
    )

    if verdict:
        matches.append(
            {
                "name": "Kesimpulan Kompetitor",
                "region": scope if scope in ("ID", "GLOBAL") else "GLOBAL",
                "channel": "VERDICT",
                "price_hint": llm_provider or "openrouter-free",
                "url": "",
                "gap_status": gap_status,
                "notes": verdict[:800],
            }
        )

    if ai_competitors:
        matches.extend(ai_competitors)
    else:
        # Fail-soft fallback: keep cleaned raw Tavily/GitHub/e-Katalog matches
        for item in ekatalog_items[:3]:
            name = item.get("nama_produk") or item.get("name") or "Produk e-Katalog LKPP"
            price = item.get("harga") or item.get("price") or "Lihat e-Katalog"
            matches.append(
                {
                    "name": str(name),
                    "region": "ID",
                    "channel": "EKATALOG",
                    "price_hint": str(price),
                    "url": item.get("url") or "https://e-katalog.lkpp.go.id",
                    "gap_status": gap_status,
                    "notes": str(item.get("penyedia") or item.get("vendor") or "LKPP e-Katalog"),
                }
            )

        for w in tavily_items[:3]:
            url = str(w.get("url") or "")
            domain = _domain_of(url)
            matches.append(
                {
                    "name": str(w.get("title") or domain)[:250],
                    "region": "ID" if domain.endswith(".id") else "GLOBAL",
                    "channel": "TAVILY_WEB",
                    "price_hint": domain,
                    "url": url,
                    "gap_status": gap_status,
                    "notes": str(w.get("content") or "")[:300],
                }
            )

        for r in repos[:3]:
            matches.append(
                {
                    "name": r.get("full_name") or r.get("name") or "GitHub Repo",
                    "region": "GLOBAL",
                    "channel": "GITHUB",
                    "price_hint": f"{r.get('stargazers_count', 0)} stars (OSS)",
                    "url": r.get("html_url") or "",
                    "gap_status": gap_status,
                    "notes": (r.get("description") or "")[:300],
                }
            )

    if not matches:
        matches.append(
            {
                "name": "No direct GitHub/web match found",
                "region": "ID" if scope == "LOCAL_ID" else "GLOBAL",
                "channel": "B2B_DIR" if ptype == "PHYSICAL" else "GITHUB",
                "price_hint": "N/A",
                "url": "",
                "gap_status": gap_status,
                "notes": f"GitHub queries: {', '.join(gh_queries) or '-'}",
            }
        )

    meta = {
        "gh_queries": gh_queries,
        "repos": len(repos),
        "web": len(tavily_items),
        "ekatalog": len(ekatalog_items),
        "gap_status": gap_status,
        "llm_provider": llm_provider,
        "extracted": len(ai_competitors),
    }
    return gap_status, matches, meta


def recheck_cluster_suppliers(cluster_id: int) -> dict[str, Any]:
    """Re-run supplier & competitor check for a single cluster and replace old matches."""
    with get_conn() as conn:
        row = conn.execute("SELECT * FROM problem_clusters WHERE id = ?", (cluster_id,)).fetchone()
    if not row:
        return {"ok": False, "reason": "Cluster not found"}
    cluster = dict(row)

    office_state.set_worker_status("supply_checker", "WORKING", f"Rechecking cluster #{cluster_id}")
    try:
        with httpx.Client(follow_redirects=True) as client:
            gap_status, matches, meta = _evaluate_cluster(client, cluster)
        replace_supplier_matches_batch(cluster_id, matches)
        office_state.set_worker_status("supply_checker", "IDLE", f"Rechecked #{cluster_id} ({gap_status})", items_delta=1)
        log_audit_event(
            "supply_checker",
            "SUPPLIER_CHECK",
            f"Rechecked cluster #{cluster_id} -> {gap_status} (gh={meta['repos']}, web={meta['web']}, lkpp={meta['ekatalog']})",
            status="OK",
            details={"cluster_id": cluster_id, **meta},
        )
        return {"ok": True, "gap_status": gap_status, "matches": matches, "meta": meta}
    except Exception as exc:
        office_state.set_worker_status("supply_checker", "ERROR", f"Recheck #{cluster_id} failed", last_error=str(exc))
        logger.exception("[SupplyChecker] Recheck failed for cluster %s", cluster_id)
        return {"ok": False, "reason": str(exc)}


def run_supplier_check_batch(limit: int = 10) -> int:
    clusters = get_clusters_by_status(status="CLUSTERED", limit=limit)
    if not clusters:
        office_state.set_worker_status("supply_checker", "IDLE", "No clusters waiting for supply check")
        return 0

    office_state.set_worker_status("supply_checker", "WORKING", f"Checking supply gap for {len(clusters)} clusters")
    checked = 0

    try:
        with httpx.Client(follow_redirects=True) as client:
            for cluster in clusters:
                _gap_status, matches, _meta = _evaluate_cluster(client, cluster)
                save_supplier_matches_batch(cluster["id"], matches)
                update_cluster_status(cluster["id"], "RESEARCHED")
                checked += 1

        office_state.set_worker_status(
            "supply_checker",
            "IDLE",
            f"Checked {checked} clusters",
            items_delta=checked,
        )
        logger.info("[SupplyChecker] Checked=%d clusters", checked)
        log_audit_event(
            "supply_checker",
            "SUPPLIER_CHECK",
            f"Checked supply gap for {checked} clusters (tavily={'on' if settings.tavily_api_key else 'off'})",
            status="OK",
            details={"checked": checked, "tavily_enabled": bool(settings.tavily_api_key)},
        )
        return checked
    except Exception as exc:
        office_state.set_worker_status("supply_checker", "ERROR", "Supply check failed", last_error=str(exc))
        logger.exception("[SupplyChecker] Unexpected failure")
        return checked
