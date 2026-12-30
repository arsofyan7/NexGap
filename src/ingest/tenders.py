import logging
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from src.config import settings
from src.db import compute_content_hash, insert_raw_signals_batch, log_audit_event
from src.ingest.rate_limiter import polite_get, polite_post
from src.state import office_state

logger = logging.getLogger(__name__)

HEADERS = {"User-Agent": "NexGap/1.0 (B2B Tender Radar; +https://github.com/nexgap)"}


def fetch_lkpp_id(client: httpx.Client) -> list[dict[str, Any]]:
    """Fetch public Indonesian procurement packages (LKPP/LPSE/SIRUP open endpoints, fail-soft)."""
    collected: list[dict[str, Any]] = []
    year = datetime.now(timezone.utc).year
    endpoints = [
        f"https://data.lkpp.go.id/api/v1/paket-sirup?tahun={year}&limit=20",
        "https://inaproc.id/api/v1/tenders?limit=20",
    ]
    for url in endpoints:
        try:
            resp = polite_get(client, "lpse_id", url, headers=HEADERS, timeout=15.0)
            if resp.status_code != 200:
                continue
            data = resp.json()
            rows = data if isinstance(data, list) else (data.get("data") or data.get("results") or [])
            for row in rows[:20]:
                pkg_id = str(row.get("kd_rup") or row.get("id") or row.get("kode_tender") or "")
                title = str(row.get("nama_paket") or row.get("title") or "").strip()
                if not title or not pkg_id:
                    continue
                pagu = row.get("pagu") or row.get("nilai_pagu") or 0
                peserta = row.get("jumlah_peserta")
                collected.append(
                    {
                        "source": "lpse_id",
                        "region": "ID",
                        "track": "PULL",
                        "title": title,
                        "summary": f"Pengadaan ID | Pagu: {pagu} | Satker: {row.get('nama_satker', '-')}",
                        "url": row.get("url") or f"https://sirup.lkpp.go.id/sirup/caripaket/detail/{pkg_id}",
                        "content_hash": compute_content_hash("lpse_id", pkg_id),
                        "metadata": {
                            "pagu": pagu,
                            "jumlah_peserta": peserta,
                            "tahun": year,
                        },
                    }
                )
            if collected:
                break
        except Exception as exc:
            logger.warning("[TenderHunter] LKPP endpoint %s error: %s", url, exc)
    return collected


def fetch_sam_gov(client: httpx.Client) -> list[dict[str, Any]]:
    if not settings.sam_gov_api_key:
        return []
    collected: list[dict[str, Any]] = []
    now = datetime.now(timezone.utc)
    posted_from = (now - timedelta(days=14)).strftime("%m/%d/%Y")
    posted_to = now.strftime("%m/%d/%Y")

    try:
        resp = polite_get(
            client,
            "sam_gov",
            "https://api.sam.gov/opportunities/v2/search",
            params={
                "api_key": settings.sam_gov_api_key,
                "postedFrom": posted_from,
                "postedTo": posted_to,
                "limit": 20,
            },
            headers=HEADERS,
            timeout=20.0,
        )
        if resp.status_code in (401, 403, 429):
            logger.warning("[TenderHunter] SAM.gov status %s", resp.status_code)
            return []
        resp.raise_for_status()
        for opp in resp.json().get("opportunitiesData", []):
            notice_id = opp.get("noticeId") or ""
            title = opp.get("title") or ""
            if not notice_id or not title:
                continue
            collected.append(
                {
                    "source": "sam_gov",
                    "region": "GLOBAL",
                    "track": "PULL",
                    "title": title,
                    "summary": (opp.get("description") or opp.get("type") or "")[:1500],
                    "url": opp.get("uiLink") or f"https://sam.gov/opp/{notice_id}/view",
                    "content_hash": compute_content_hash("sam_gov", notice_id),
                    "metadata": {
                        "department": opp.get("department"),
                        "naics": opp.get("naicsCode"),
                        "posted_date": opp.get("postedDate"),
                    },
                }
            )
    except Exception as exc:
        logger.warning("[TenderHunter] SAM.gov error: %s", exc)
    return collected


def fetch_eu_ted(client: httpx.Client) -> list[dict[str, Any]]:
    """Fetch public EU procurement notices via TED Search API v3."""
    collected: list[dict[str, Any]] = []
    try:
        resp = polite_post(
            client,
            "eu_ted",
            "https://api.ted.europa.eu/v3/notices/search",
            json={
                "query": "notice-type=cn-standard",
                "fields": ["ND", "TI", "PD", "CY"],
                "limit": 15,
            },
            headers={**HEADERS, "Content-Type": "application/json"},
            timeout=20.0,
        )
        if resp.status_code != 200:
            logger.warning("[TenderHunter] EU TED status %s", resp.status_code)
            return []
        for notice in resp.json().get("notices", []):
            nd = str(notice.get("ND") or "")
            ti = notice.get("TI")
            title = ti.get("eng") if isinstance(ti, dict) else str(ti or "")
            if not nd or not title:
                continue
            collected.append(
                {
                    "source": "eu_ted",
                    "region": "GLOBAL",
                    "track": "PULL",
                    "title": title[:500],
                    "summary": f"EU TED Notice {nd} | Country: {notice.get('CY', '-')}",
                    "url": f"https://ted.europa.eu/en/notice/-/detail/{nd}",
                    "content_hash": compute_content_hash("eu_ted", nd),
                    "metadata": {
                        "publication_date": notice.get("PD"),
                        "country": notice.get("CY"),
                    },
                }
            )
    except Exception as exc:
        logger.warning("[TenderHunter] EU TED error: %s", exc)
    return collected


def run_tenders_ingest() -> int:
    office_state.set_worker_status("tender_hunter", "WORKING", "Scanning LPSE/LKPP, SAM.gov, EU TED")
    all_items: list[dict[str, Any]] = []
    errors: list[str] = []

    try:
        with httpx.Client(follow_redirects=True) as client:
            for name, fn in (
                ("LKPP/SIRUP", fetch_lkpp_id),
                ("SAM.gov", fetch_sam_gov),
                ("EU TED", fetch_eu_ted),
            ):
                try:
                    office_state.set_worker_status("tender_hunter", "WORKING", f"Scanning {name}")
                    all_items.extend(fn(client))
                except Exception as exc:
                    errors.append(f"{name}: {exc}")

        inserted = insert_raw_signals_batch(all_items)
        if errors and not all_items:
            office_state.set_worker_status("tender_hunter", "ERROR", "Tender ingest failed", last_error="; ".join(errors))
        else:
            office_state.set_worker_status(
                "tender_hunter",
                "IDLE",
                f"Done ({inserted} new tenders)",
                items_delta=inserted,
                last_error="; ".join(errors) if errors else None,
            )
        logger.info("[TenderHunter] Collected=%d, Inserted=%d", len(all_items), inserted)
        log_audit_event(
            "tender_hunter",
            "INGEST",
            f"Tenders ingest: {inserted} new / {len(all_items)} collected",
            status="ERROR" if (errors and not all_items) else "OK",
            details={"collected": len(all_items), "inserted": inserted, "errors": errors[:5]},
        )
        return inserted
    except Exception as exc:
        office_state.set_worker_status("tender_hunter", "ERROR", "Unexpected tender error", last_error=str(exc))
        logger.exception("[TenderHunter] Unexpected failure")
        return 0
