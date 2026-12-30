import json
import logging
from typing import Any

import httpx

from src.config import settings
from src.db import (
    get_clusters_by_status,
    log_audit_event,
    save_supplier_matches_batch,
    update_cluster_status,
)
from src.ingest.rate_limiter import polite_get
from src.state import office_state

logger = logging.getLogger(__name__)

HEADERS = {"User-Agent": "NexGap/1.0 (Supply Gap Checker; +https://github.com/nexgap)"}


def _search_github_repos(client: httpx.Client, query: str) -> list[dict[str, Any]]:
    gh_headers = {**HEADERS, "Accept": "application/vnd.github+json"}
    if settings.github_token:
        gh_headers["Authorization"] = f"Bearer {settings.github_token}"
    try:
        resp = polite_get(
            client,
            "github",
            "https://api.github.com/search/repositories",
            params={"q": query, "sort": "stars", "order": "desc", "per_page": 5},
            headers=gh_headers,
            timeout=15.0,
        )
        if resp.status_code in (403, 429):
            logger.warning("[SupplyChecker] GitHub search rate limited (%s)", resp.status_code)
            return []
        resp.raise_for_status()
        return resp.json().get("items", [])
    except Exception as exc:
        logger.warning("[SupplyChecker] GitHub search error for '%s': %s", query, exc)
        return []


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
) -> str:
    if product_type == "PHYSICAL":
        if ekatalog_count == 0 and repo_count == 0:
            return "BLUE_OCEAN"
        if ekatalog_count == 0 and (repo_count > 0 or market_scope == "ARBITRAGE"):
            return "ARBITRAGE_READY"
        if ekatalog_count < 3:
            return "WEAK_SUPPLY"
        return "SATURATED"

    if repo_count == 0:
        return "BLUE_OCEAN"
    if market_scope in ("LOCAL_ID", "ARBITRAGE") and max_stars >= 200:
        return "ARBITRAGE_READY"
    if max_stars < 200:
        return "WEAK_SUPPLY"
    return "SATURATED"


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
                try:
                    kws = json.loads(cluster.get("search_keywords") or "[]")
                except Exception:
                    kws = []
                query = " ".join(kws[:3]).strip() or cluster["title"]

                ptype = cluster.get("product_type", "SOFTWARE")
                repos = _search_github_repos(client, query)
                ekatalog_items = _search_ekatalog_lkpp(client, query) if ptype in ("PHYSICAL", "HYBRID") else []
                max_stars = max((int(r.get("stargazers_count", 0)) for r in repos), default=0)
                gap_status = _classify_gap(
                    ptype,
                    cluster.get("market_scope", "GLOBAL"),
                    len(repos),
                    max_stars,
                    ekatalog_count=len(ekatalog_items),
                )

                matches: list[dict[str, Any]] = []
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
                            "name": "No direct GitHub/open-source match found",
                            "region": "ID" if cluster.get("market_scope") == "LOCAL_ID" else "GLOBAL",
                            "channel": "B2B_DIR" if cluster.get("product_type") == "PHYSICAL" else "GITHUB",
                            "price_hint": "N/A",
                            "url": "",
                            "gap_status": gap_status,
                            "notes": f"Query: {query}",
                        }
                    )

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
            f"Checked supply gap for {checked} clusters",
            status="OK",
            details={"checked": checked},
        )
        return checked
    except Exception as exc:
        office_state.set_worker_status("supply_checker", "ERROR", "Supply check failed", last_error=str(exc))
        logger.exception("[SupplyChecker] Unexpected failure")
        return checked
