import asyncio
import csv
import io
import json
import os
import signal
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import BackgroundTasks, FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, Response, StreamingResponse
from pydantic import BaseModel

from src.analyzer.cluster import run_clustering_batch
from src.analyzer.scorer import generate_deep_dive, run_scoring_batch
from src.analyzer.supplier_check import recheck_cluster_suppliers, run_supplier_check_batch
from src.db import (
    count_opportunities,
    create_custom_topic,
    delete_custom_topic,
    get_content_asset,
    get_custom_topic,
    get_opportunities_for_export,
    get_opportunity_detail,
    get_topic_velocity_detail,
    get_topic_velocity_overview,
    list_audit_logs,
    list_content_assets,
    list_custom_topics,
    list_opportunities,
    list_smoke_tests,
    list_topic_velocity,
    log_audit_event,
    set_custom_topic_status,
    set_opportunity_decision,
    update_content_asset,
    upsert_smoke_test,
)
from src.growth.content_director import generate_content_pack, generate_trojan_horse
from src.growth.distribution import (
    check_threads_token_expiry,
    generate_sniper_drafts,
    get_daily_cap_status,
    publish_approved_threads,
    sync_threads_metrics,
)
from src.ingest.topics import expand_topic_keywords, run_focus_topics_ingest
from src.state import office_state

STATIC_INDEX = os.path.join(os.path.dirname(__file__), "static", "index.html")

shutdown_event = asyncio.Event()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    shutdown_event.clear()
    loop = asyncio.get_running_loop()
    prev_handlers = {}

    for sig in (signal.SIGINT, getattr(signal, "SIGTERM", None)):
        if sig is None:
            continue
        prev = signal.getsignal(sig)
        prev_handlers[sig] = prev

        def _on_signal(signum, frame, _prev=prev):
            loop.call_soon_threadsafe(shutdown_event.set)
            if callable(_prev):
                _prev(signum, frame)

        try:
            signal.signal(sig, _on_signal)
        except ValueError:
            pass

    try:
        yield
    finally:
        shutdown_event.set()
        for sig, prev in prev_handlers.items():
            try:
                signal.signal(sig, prev)
            except ValueError:
                pass


app = FastAPI(title="NexGap Virtual Office", version="1.0.0", lifespan=lifespan)


class DecisionRequest(BaseModel):
    decision: Literal["SHORTLIST", "DEEP_DIVE", "SMOKE_TEST", "LAUNCH", "ARCHIVE"]
    force: bool = False


class ContentAssetPatchRequest(BaseModel):
    status: Literal["DRAFT", "APPROVED", "SKIPPED", "PUBLISHED"] | None = None
    body_markdown: str | None = None
    title: str | None = None


class TrojanHorseRequest(BaseModel):
    language: Literal["ID", "EN"] = "ID"


class SniperDraftRequest(BaseModel):
    opportunity_id: int | None = None
    limit: int = 3


def _execute_growth_pack(opp_id: int) -> None:
    generate_content_pack(opp_id)
    generate_sniper_drafts(opp_id=opp_id, limit=2)


class TopicCreateRequest(BaseModel):
    topic: str
    run_now: bool = True


class TopicStatusRequest(BaseModel):
    status: Literal["ACTIVE", "PAUSED"]


def _execute_topic_pipeline(topic_row: dict) -> None:
    run_focus_topics_ingest(topic_row)
    run_clustering_batch(batch_size=20)
    run_supplier_check_batch(limit=10)
    run_scoring_batch(limit=10)


@app.get("/", include_in_schema=False)
async def serve_dashboard() -> FileResponse:
    if not os.path.exists(STATIC_INDEX):
        raise HTTPException(status_code=404, detail="Dashboard UI not found")
    return FileResponse(STATIC_INDEX)


@app.get("/api/office-status")
async def get_office_status() -> dict:
    return office_state.get_snapshot()


@app.get("/api/stream")
async def stream_office_status(request: Request) -> StreamingResponse:
    async def event_generator():
        last_sent = ""
        ticks = 0
        try:
            while not shutdown_event.is_set():
                if await request.is_disconnected():
                    break
                snap = office_state.get_snapshot()
                payload = json.dumps(snap, ensure_ascii=False)
                if payload != last_sent:
                    last_sent = payload
                    ticks = 0
                    yield f"data: {payload}\n\n"
                else:
                    ticks += 1
                    if ticks >= 15:
                        ticks = 0
                        yield ": keepalive\n\n"
                try:
                    await asyncio.wait_for(shutdown_event.wait(), timeout=1.0)
                    break
                except asyncio.TimeoutError:
                    pass
        except asyncio.CancelledError:
            return

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/api/opportunities")
async def api_list_opportunities(
    scope: str | None = Query(default=None),
    type: str | None = Query(default=None),
    status: str | None = Query(default=None),
    min_score: float | None = Query(default=None),
    q: str | None = Query(default=None),
    sort: Literal["score", "newest", "evidence", "demand", "gap"] = Query(default="score"),
    limit: int = Query(default=10, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
) -> dict:
    total = count_opportunities(
        scope=scope,
        product_type=type,
        status=status,
        min_score=min_score,
        search=q,
    )
    items = list_opportunities(
        scope=scope,
        product_type=type,
        status=status,
        min_score=min_score,
        search=q,
        sort=sort,
        limit=limit,
        offset=offset,
    )
    return {"items": items, "count": len(items), "total": total, "limit": limit, "offset": offset}


def _csv_safe(val: object) -> str:
    """Prevent Excel/Sheets formula injection on exported CSV cells."""
    text = "" if val is None else str(val)
    if text and text[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + text
    return text


@app.get("/api/opportunities/export.csv")
async def api_export_opportunities_csv(
    ids: str | None = Query(default=None),
    scope: str | None = Query(default=None),
    type: str | None = Query(default=None),
    status: str | None = Query(default=None),
    min_score: float | None = Query(default=None),
    q: str | None = Query(default=None),
    sort: Literal["score", "newest", "evidence", "demand", "gap"] = Query(default="score"),
) -> StreamingResponse:
    parsed_ids: list[int] | None = None
    if ids:
        parsed_ids = []
        for part in ids.split(","):
            part = part.strip()
            if part.isdigit():
                parsed_ids.append(int(part))
        if not parsed_ids:
            raise HTTPException(status_code=400, detail="Parameter ids tidak valid.")

    rows = get_opportunities_for_export(
        ids=parsed_ids,
        scope=scope,
        product_type=type,
        status=status,
        min_score=min_score,
        search=q,
        sort=sort,
    )

    buf = io.StringIO()
    # UTF-8 BOM helps Excel on Windows open Indonesian characters properly
    buf.write("\ufeff")
    writer = csv.writer(buf)
    writer.writerow([
        "id", "title", "score_total", "score_demand", "score_supply_gap",
        "score_feasibility", "score_research", "product_type", "market_scope",
        "signal_type", "gap_status", "recommended_action", "user_decision",
        "evidence_count", "target_user", "willingness_to_pay_signal",
        "brief_markdown", "suppliers", "evidence_urls", "created_at", "updated_at",
    ])
    for r in rows:
        writer.writerow([
            _csv_safe(r.get("id")),
            _csv_safe(r.get("title")),
            _csv_safe(r.get("score_total")),
            _csv_safe(r.get("score_demand")),
            _csv_safe(r.get("score_supply_gap")),
            _csv_safe(r.get("score_feasibility")),
            _csv_safe(r.get("score_research")),
            _csv_safe(r.get("product_type")),
            _csv_safe(r.get("market_scope")),
            _csv_safe(r.get("signal_type")),
            _csv_safe(r.get("gap_status")),
            _csv_safe(r.get("recommended_action")),
            _csv_safe(r.get("user_decision")),
            _csv_safe(r.get("evidence_count")),
            _csv_safe(r.get("target_user")),
            _csv_safe(r.get("willingness_to_pay_signal")),
            _csv_safe(r.get("brief_markdown")),
            _csv_safe(r.get("suppliers")),
            _csv_safe(r.get("evidence_urls")),
            _csv_safe(r.get("created_at")),
            _csv_safe(r.get("updated_at")),
        ])

    log_audit_event(
        "ceo",
        "EXPORT",
        f"Exported {len(rows)} opportunities to CSV",
        status="OK",
        details={"mode": "selected" if parsed_ids else "filtered", "count": len(rows)},
    )

    csv_bytes = buf.getvalue().encode("utf-8")
    return Response(
        content=csv_bytes,
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": 'attachment; filename="nexgap-opportunities.csv"',
            "X-Content-Type-Options": "nosniff",
            "Cache-Control": "no-store",
        },
    )


@app.get("/api/opportunities/{opp_id}")
async def api_get_opportunity(opp_id: int) -> dict:
    detail = get_opportunity_detail(opp_id)
    if not detail:
        raise HTTPException(status_code=404, detail="Opportunity not found")
    return detail


@app.post("/api/opportunities/{opp_id}/recheck-suppliers")
async def api_recheck_opportunity_suppliers(opp_id: int) -> dict:
    detail = get_opportunity_detail(opp_id)
    if not detail:
        raise HTTPException(status_code=404, detail="Opportunity not found")
    result = await asyncio.to_thread(recheck_cluster_suppliers, int(detail["cluster_id"]))
    if not result.get("ok"):
        raise HTTPException(status_code=500, detail=result.get("reason") or "Gagal cek ulang supplier")
    return result


@app.post("/api/opportunities/{opp_id}/decision")
async def api_decide_opportunity(
    opp_id: int,
    body: DecisionRequest,
    background_tasks: BackgroundTasks,
) -> dict:
    detail = get_opportunity_detail(opp_id)
    if not detail:
        raise HTTPException(status_code=404, detail="Opportunity not found")

    set_opportunity_decision(opp_id, body.decision)
    log_audit_event("ceo", "DECISION", f"Opportunity #{opp_id} -> {body.decision}", status="OK", details={"opportunity_id": opp_id, "decision": body.decision})
    response: dict = {"ok": True, "id": opp_id, "decision": body.decision}

    if body.decision == "DEEP_DIVE":
        breakdown, was_cached = await asyncio.to_thread(generate_deep_dive, opp_id, body.force)
        updated = get_opportunity_detail(opp_id) or {}
        response["deep_dive_markdown"] = breakdown
        response["deep_dive_cached"] = was_cached
        response["deep_dive_updated_at"] = updated.get("deep_dive_updated_at")
    elif body.decision == "SMOKE_TEST":
        smoke = upsert_smoke_test(opp_id, goal_signups=50, deadline_days=7)
        response["smoke_test"] = smoke
        background_tasks.add_task(_execute_growth_pack, opp_id)
        response["content_pack_queued"] = True
    elif body.decision == "LAUNCH":
        background_tasks.add_task(_execute_growth_pack, opp_id)
        response["content_pack_queued"] = True

    return response


@app.get("/api/trends")
async def api_list_trends(limit: int = Query(default=5, ge=1, le=200)) -> dict:
    items = list_topic_velocity(limit=limit)
    total = len(list_topic_velocity(limit=200))
    return {"items": items, "count": len(items), "total": total}


@app.get("/api/trends/overview")
async def api_trend_overview() -> dict:
    return get_topic_velocity_overview(limit=200)


@app.get("/api/trends/detail")
async def api_trend_detail(keyword: str = Query(..., min_length=1)) -> dict:
    detail = get_topic_velocity_detail(keyword)
    if not detail:
        raise HTTPException(status_code=404, detail="Topic velocity keyword not found")
    return detail


@app.get("/api/topics")
async def api_list_topics() -> dict:
    items = list_custom_topics(active_only=False)
    return {"items": items, "count": len(items)}


@app.post("/api/topics")
async def api_create_topic(body: TopicCreateRequest, background_tasks: BackgroundTasks) -> dict:
    clean = body.topic.strip()
    if len(clean) < 3:
        raise HTTPException(status_code=400, detail="Topik minimal 3 karakter")

    queries = await asyncio.to_thread(expand_topic_keywords, clean)
    row = create_custom_topic(clean, queries)
    row["queries"] = queries

    if body.run_now:
        background_tasks.add_task(_execute_topic_pipeline, row)

    return {"ok": True, "item": row, "running": body.run_now}


@app.patch("/api/topics/{topic_id}")
async def api_toggle_topic(topic_id: int, body: TopicStatusRequest) -> dict:
    existing = get_custom_topic(topic_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Topic not found")
    set_custom_topic_status(topic_id, body.status)
    return {"ok": True, "id": topic_id, "status": body.status}


@app.post("/api/topics/{topic_id}/run")
async def api_run_topic_now(topic_id: int, background_tasks: BackgroundTasks) -> dict:
    existing = get_custom_topic(topic_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Topic not found")
    background_tasks.add_task(_execute_topic_pipeline, existing)
    return {"ok": True, "id": topic_id, "running": True}


@app.delete("/api/topics/{topic_id}")
async def api_delete_topic(topic_id: int) -> dict:
    existing = get_custom_topic(topic_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Topic not found")
    delete_custom_topic(topic_id)
    return {"ok": True, "id": topic_id}


@app.get("/api/growth/caps")
async def api_growth_caps() -> dict:
    return {**get_daily_cap_status(), "token": check_threads_token_expiry()}


@app.get("/api/growth/token-status")
async def api_growth_token_status() -> dict:
    return check_threads_token_expiry()


@app.post("/api/growth/publish-threads")
async def api_growth_publish_threads() -> dict:
    return await asyncio.to_thread(publish_approved_threads, 1)


@app.post("/api/growth/sync-metrics")
async def api_growth_sync_metrics() -> dict:
    return await asyncio.to_thread(sync_threads_metrics)


@app.get("/api/content-assets")
async def api_list_content_assets(
    opportunity_id: int | None = Query(default=None),
    channel: str | None = Query(default=None),
    status: str | None = Query(default=None),
) -> dict:
    items = list_content_assets(opportunity_id=opportunity_id, channel=channel, status=status)
    return {"items": items, "count": len(items), "caps": get_daily_cap_status()}


@app.post("/api/opportunities/{opp_id}/content-pack")
async def api_generate_content_pack(opp_id: int, background_tasks: BackgroundTasks) -> dict:
    detail = get_opportunity_detail(opp_id)
    if not detail:
        raise HTTPException(status_code=404, detail="Opportunity not found")
    background_tasks.add_task(_execute_growth_pack, opp_id)
    return {"ok": True, "id": opp_id, "queued": True}


@app.post("/api/content-assets/trojan-horse")
async def api_create_trojan_horse(body: TrojanHorseRequest, background_tasks: BackgroundTasks) -> dict:
    background_tasks.add_task(generate_trojan_horse, body.language)
    return {"ok": True, "queued": True, "language": body.language}


@app.post("/api/content-assets/sniper")
async def api_create_sniper_drafts(body: SniperDraftRequest, background_tasks: BackgroundTasks) -> dict:
    caps = get_daily_cap_status()
    if caps["sniper_remaining"] <= 0:
        raise HTTPException(
            status_code=429,
            detail=f"Daily sniper cap tercapai ({caps['sniper_drafted_today']}/{caps['sniper_cap']}). Coba lagi besok.",
        )
    background_tasks.add_task(generate_sniper_drafts, body.opportunity_id, body.limit)
    return {"ok": True, "queued": True, "remaining": caps["sniper_remaining"]}


@app.patch("/api/content-assets/{asset_id}")
async def api_patch_content_asset(asset_id: int, body: ContentAssetPatchRequest) -> dict:
    existing = get_content_asset(asset_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Content asset not found")
    update_content_asset(
        asset_id,
        status=body.status,
        body_markdown=body.body_markdown,
        title=body.title,
    )
    if body.status:
        log_audit_event("ceo", "DECISION", f"Content asset #{asset_id} -> {body.status}", status="OK", details={"asset_id": asset_id, "status": body.status})
    return {"ok": True, "id": asset_id, "item": get_content_asset(asset_id)}


@app.get("/api/smoke-tests")
async def api_list_smoke_tests() -> dict:
    items = list_smoke_tests()
    return {"items": items, "count": len(items)}


@app.get("/api/audit-logs")
async def api_list_audit_logs(
    worker: str | None = Query(default=None),
    action: str | None = Query(default=None),
    status: str | None = Query(default=None),
    limit: int = Query(default=100),
) -> dict:
    items = list_audit_logs(worker_id=worker, action=action, status=status, limit=limit)
    return {"items": items, "count": len(items)}
