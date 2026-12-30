from datetime import datetime, timezone
from threading import Lock
from typing import Any

ROSTER = [
    ("social_scout", "Social Scout"),
    ("tender_hunter", "Tender Hunter"),
    ("research_analyst", "Research Analyst"),
    ("product_strategist", "Product Strategist"),
    ("supply_checker", "Supply Chain Checker"),
    ("feasibility_lead", "Feasibility Lead"),
    ("exec_assistant", "Executive Assistant"),
    ("content_director", "Content Director"),
    ("distribution_specialist", "Distribution Specialist"),
]


class OfficeState:
    """In-memory state store for the 9 AI workers (no microSD writes)."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._active_llm_provider: str = "none"
        self._updated_at: str = _utc_now()
        self._workers: dict[str, dict[str, Any]] = {
            wid: {
                "id": wid,
                "name": wname,
                "status": "IDLE",
                "current_task": "Waiting for schedule",
                "items_processed_today": 0,
                "last_run": None,
                "last_error": None,
            }
            for wid, wname in ROSTER
        }

    def set_worker_status(
        self,
        worker_id: str,
        status: str,
        current_task: str | None = None,
        items_delta: int = 0,
        last_error: str | None = None,
    ) -> None:
        with self._lock:
            w = self._workers.get(worker_id)
            if not w:
                return
            w["status"] = status
            if current_task is not None:
                w["current_task"] = current_task
            if items_delta:
                w["items_processed_today"] += items_delta
            if status in ("IDLE", "WAITING_APPROVAL", "ERROR"):
                w["last_run"] = _utc_now()
            w["last_error"] = last_error
            self._updated_at = _utc_now()

    def set_active_llm_provider(self, provider: str) -> None:
        with self._lock:
            self._active_llm_provider = provider
            self._updated_at = _utc_now()

    def get_snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "app": "NexGap",
                "updated_at": self._updated_at,
                "active_llm_provider": self._active_llm_provider,
                "workers": [dict(self._workers[wid]) for wid, _ in ROSTER],
            }


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


office_state = OfficeState()
