import difflib
import hashlib
import json
import os
import re
import sqlite3
from contextlib import contextmanager
from typing import Any, Iterator

from src.config import settings

_DEDUP_STOPWORDS = frozenset({
    "the", "and", "for", "with", "from", "that", "this", "of", "in", "to",
    "on", "a", "an", "by", "or", "is", "are", "as", "at", "be", "into",
    "yang", "dan", "di", "ke", "dari", "untuk", "dengan", "pada", "atau", "ini", "itu",
})


def _normalize_text(text: str) -> str:
    tokens = [t for t in re.findall(r"[a-z0-9]+", (text or "").lower()) if len(t) >= 2 and t not in _DEDUP_STOPWORDS]
    return " ".join(tokens)


def _token_set(text: str) -> set[str]:
    return set(_normalize_text(text).split())


def _jaccard(a: set[str], b: set[str]) -> float:
    if not a or not b:
        return 0.0
    return len(a & b) / len(a | b)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS raw_signals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    region TEXT NOT NULL DEFAULT 'GLOBAL',
    track TEXT NOT NULL,
    title TEXT NOT NULL,
    summary TEXT,
    url TEXT,
    content_hash TEXT NOT NULL UNIQUE,
    metadata_json TEXT DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'NEW',
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_raw_signals_status_track ON raw_signals(status, track);
CREATE INDEX IF NOT EXISTS idx_raw_signals_created ON raw_signals(created_at);

CREATE TABLE IF NOT EXISTS topic_velocity (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    keyword TEXT NOT NULL,
    source TEXT NOT NULL,
    window_90d_count INTEGER NOT NULL DEFAULT 0,
    prev_90d_count INTEGER NOT NULL DEFAULT 0,
    growth_ratio REAL NOT NULL DEFAULT 1.0,
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(keyword, source)
);

CREATE TABLE IF NOT EXISTS problem_clusters (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT NOT NULL,
    product_type TEXT NOT NULL,
    signal_type TEXT NOT NULL,
    market_scope TEXT NOT NULL,
    target_user TEXT,
    willingness_to_pay_signal TEXT,
    evidence_count INTEGER NOT NULL DEFAULT 1,
    search_keywords TEXT DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'CLUSTERED',
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_clusters_status ON problem_clusters(status);

CREATE TABLE IF NOT EXISTS cluster_evidence (
    cluster_id INTEGER NOT NULL,
    raw_signal_id INTEGER NOT NULL,
    PRIMARY KEY (cluster_id, raw_signal_id),
    FOREIGN KEY (cluster_id) REFERENCES problem_clusters(id) ON DELETE CASCADE,
    FOREIGN KEY (raw_signal_id) REFERENCES raw_signals(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS supplier_matches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    cluster_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    region TEXT NOT NULL DEFAULT 'GLOBAL',
    channel TEXT,
    price_hint TEXT,
    url TEXT,
    gap_status TEXT NOT NULL,
    notes TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    FOREIGN KEY (cluster_id) REFERENCES problem_clusters(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS opportunities (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    cluster_id INTEGER NOT NULL UNIQUE,
    score_total REAL NOT NULL,
    score_demand REAL NOT NULL,
    score_supply_gap REAL NOT NULL,
    score_feasibility REAL NOT NULL,
    score_research REAL NOT NULL,
    recommended_action TEXT NOT NULL,
    brief_markdown TEXT NOT NULL,
    deep_dive_markdown TEXT,
    deep_dive_updated_at TEXT,
    user_decision TEXT DEFAULT 'PENDING',
    notified_telegram INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    FOREIGN KEY (cluster_id) REFERENCES problem_clusters(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS custom_topics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic TEXT NOT NULL UNIQUE,
    search_queries TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'ACTIVE',
    last_run_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS content_assets (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    opportunity_id INTEGER,
    asset_type TEXT NOT NULL,
    channel TEXT NOT NULL,
    language TEXT NOT NULL DEFAULT 'ID',
    title TEXT,
    body_markdown TEXT NOT NULL,
    target_url TEXT,
    status TEXT NOT NULL DEFAULT 'DRAFT',
    external_post_id TEXT,
    metrics_json TEXT DEFAULT '{}',
    scheduled_at TEXT,
    published_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    FOREIGN KEY (opportunity_id) REFERENCES opportunities(id) ON DELETE SET NULL
);

CREATE INDEX IF NOT EXISTS idx_content_assets_status_channel ON content_assets(status, channel);
CREATE INDEX IF NOT EXISTS idx_content_assets_opp ON content_assets(opportunity_id);

CREATE TABLE IF NOT EXISTS smoke_tests (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    opportunity_id INTEGER NOT NULL UNIQUE,
    cta_url TEXT,
    goal_signups INTEGER NOT NULL DEFAULT 50,
    current_signups INTEGER NOT NULL DEFAULT 0,
    deadline_at TEXT,
    status TEXT NOT NULL DEFAULT 'RUNNING',
    notes TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    FOREIGN KEY (opportunity_id) REFERENCES opportunities(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS audit_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    worker_id TEXT NOT NULL,
    action TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'OK',
    summary TEXT NOT NULL,
    details_json TEXT DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_audit_logs_created ON audit_logs(created_at);
CREATE INDEX IF NOT EXISTS idx_audit_logs_worker ON audit_logs(worker_id);
"""


def compute_content_hash(source: str, canonical_id: str) -> str:
    raw = f"{source.strip().lower()}::{canonical_id.strip()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


@contextmanager
def get_conn(db_path: str | None = None) -> Iterator[sqlite3.Connection]:
    path = db_path or settings.db_path
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)

    conn = sqlite3.connect(path, timeout=15.0)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        conn.execute("PRAGMA temp_store = MEMORY;")
        conn.execute("PRAGMA cache_size = -16000;")
        conn.execute("PRAGMA foreign_keys = ON;")
        yield conn
    finally:
        conn.close()


def init_db(db_path: str | None = None) -> None:
    with get_conn(db_path) as conn:
        conn.executescript(SCHEMA_SQL)
        # Safe additive migration for existing SQLite databases
        opp_cols = {r["name"] for r in conn.execute("PRAGMA table_info(opportunities)").fetchall()}
        if "deep_dive_markdown" not in opp_cols:
            conn.execute("ALTER TABLE opportunities ADD COLUMN deep_dive_markdown TEXT")
        if "deep_dive_updated_at" not in opp_cols:
            conn.execute("ALTER TABLE opportunities ADD COLUMN deep_dive_updated_at TEXT")
        conn.commit()


def insert_raw_signals_batch(items: list[dict[str, Any]], db_path: str | None = None) -> int:
    """Batched insert into raw_signals with deduplication via content_hash."""
    if not items:
        return 0
    inserted = 0
    with get_conn(db_path) as conn:
        for item in items:
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO raw_signals
                    (source, region, track, title, summary, url, content_hash, metadata_json, status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    item["source"],
                    item.get("region", "GLOBAL"),
                    item["track"],
                    item["title"][:500],
                    (item.get("summary") or "")[:2000],
                    item.get("url") or "",
                    item["content_hash"],
                    json.dumps(item.get("metadata") or {}, ensure_ascii=False),
                    item.get("status", "NEW"),
                ),
            )
            inserted += cur.rowcount
        conn.commit()
    return inserted


def upsert_topic_velocity_batch(rows: list[dict[str, Any]], db_path: str | None = None) -> None:
    if not rows:
        return
    with get_conn(db_path) as conn:
        for r in rows:
            conn.execute(
                """
                INSERT INTO topic_velocity (keyword, source, window_90d_count, prev_90d_count, growth_ratio, updated_at)
                VALUES (?, ?, ?, ?, ?, datetime('now'))
                ON CONFLICT(keyword, source) DO UPDATE SET
                    window_90d_count = excluded.window_90d_count,
                    prev_90d_count = excluded.prev_90d_count,
                    growth_ratio = excluded.growth_ratio,
                    updated_at = datetime('now')
                """,
                (
                    r["keyword"],
                    r["source"],
                    int(r["window_90d_count"]),
                    int(r["prev_90d_count"]),
                    float(r["growth_ratio"]),
                ),
            )
        conn.commit()


def get_new_raw_signals(limit: int = 20, track: str | None = None, db_path: str | None = None) -> list[dict[str, Any]]:
    with get_conn(db_path) as conn:
        if track:
            rows = conn.execute(
                "SELECT * FROM raw_signals WHERE status = 'NEW' AND track = ? ORDER BY id ASC LIMIT ?",
                (track, limit),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM raw_signals WHERE status = 'NEW' ORDER BY id ASC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(r) for r in rows]


def mark_raw_signals_status(signal_ids: list[int], status: str, db_path: str | None = None) -> None:
    if not signal_ids:
        return
    placeholders = ",".join("?" for _ in signal_ids)
    with get_conn(db_path) as conn:
        conn.execute(
            f"UPDATE raw_signals SET status = ? WHERE id IN ({placeholders})",
            [status, *signal_ids],
        )
        conn.commit()


def get_recent_clusters_summary(limit: int = 40, db_path: str | None = None) -> list[dict[str, Any]]:
    """Compact list of existing clusters for LLM duplicate awareness (lightweight, RAM-friendly)."""
    with get_conn(db_path) as conn:
        rows = conn.execute(
            """
            SELECT id, title, product_type, market_scope, search_keywords, status
            FROM problem_clusters
            ORDER BY updated_at DESC, id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        result: list[dict[str, Any]] = []
        for r in rows:
            try:
                kws = json.loads(r["search_keywords"] or "[]")[:3]
            except Exception:
                kws = []
            result.append(
                {
                    "id": r["id"],
                    "title": r["title"],
                    "product_type": r["product_type"],
                    "market_scope": r["market_scope"],
                    "keywords": kws,
                    "status": r["status"],
                }
            )
        return result


def find_duplicate_cluster(
    cluster_data: dict[str, Any],
    db_path: str | None = None,
) -> dict[str, Any] | None:
    """Deterministic Python duplicate check (no extra DB column or dependencies).

    Returns the matching existing cluster dict (id, title, status) or None.
    """
    new_title_norm = _normalize_text(cluster_data.get("title", ""))
    new_title_tokens = set(new_title_norm.split())
    if not new_title_tokens:
        return None

    new_kw_tokens = _token_set(" ".join(str(k) for k in (cluster_data.get("keywords_for_search") or [])))
    new_ptype = (cluster_data.get("product_type") or "").upper()

    with get_conn(db_path) as conn:
        rows = conn.execute(
            "SELECT id, title, product_type, search_keywords, status FROM problem_clusters"
        ).fetchall()

    for row in rows:
        old_title_norm = _normalize_text(row["title"])
        old_title_tokens = set(old_title_norm.split())
        if not old_title_tokens:
            continue

        # 1. Exact normalized title match
        if new_title_norm == old_title_norm:
            return dict(row)

        # 2. High character similarity on normalized title
        if difflib.SequenceMatcher(None, new_title_norm, old_title_norm).ratio() >= 0.84:
            return dict(row)

        # 3. High token overlap on title
        title_j = _jaccard(new_title_tokens, old_title_tokens)
        if title_j >= 0.60:
            return dict(row)

        # 4. Same product_type + moderate title overlap + strong keyword overlap
        if new_ptype and (row["product_type"] or "").upper() == new_ptype and title_j >= 0.40:
            try:
                old_kws = json.loads(row["search_keywords"] or "[]")
            except Exception:
                old_kws = []
            old_kw_tokens = _token_set(" ".join(str(k) for k in old_kws))
            if len(new_kw_tokens) >= 2 and len(old_kw_tokens) >= 2 and _jaccard(new_kw_tokens, old_kw_tokens) >= 0.50:
                return dict(row)

    return None


def merge_evidence_into_cluster(
    cluster_id: int,
    signal_ids: list[int],
    db_path: str | None = None,
) -> int:
    """Attach new evidence signals to an existing cluster without creating a duplicate row.

    Returns the number of newly linked evidence rows.
    """
    if not signal_ids:
        return 0
    added = 0
    with get_conn(db_path) as conn:
        for sid in signal_ids:
            cur = conn.execute(
                "INSERT OR IGNORE INTO cluster_evidence (cluster_id, raw_signal_id) VALUES (?, ?)",
                (cluster_id, sid),
            )
            added += cur.rowcount
            conn.execute("UPDATE raw_signals SET status = 'CLUSTERED' WHERE id = ?", (sid,))
        if added > 0:
            conn.execute(
                """
                UPDATE problem_clusters
                SET evidence_count = (SELECT COUNT(*) FROM cluster_evidence WHERE cluster_id = ?),
                    updated_at = datetime('now')
                WHERE id = ?
                """,
                (cluster_id, cluster_id),
            )
        conn.commit()
    return added


def create_cluster_with_evidence(
    cluster_data: dict[str, Any],
    signal_ids: list[int],
    db_path: str | None = None,
) -> int:
    with get_conn(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO problem_clusters
                (title, product_type, signal_type, market_scope, target_user,
                 willingness_to_pay_signal, evidence_count, search_keywords, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                cluster_data["title"],
                cluster_data.get("product_type", "SOFTWARE"),
                cluster_data.get("signal_type", "DEMAND_NOW"),
                cluster_data.get("market_scope", "GLOBAL"),
                cluster_data.get("target_user", ""),
                cluster_data.get("willingness_to_pay_signal", ""),
                len(signal_ids),
                json.dumps(cluster_data.get("keywords_for_search") or [], ensure_ascii=False),
                "CLUSTERED",
            ),
        )
        cluster_id = int(cur.lastrowid)
        for sid in signal_ids:
            conn.execute(
                "INSERT OR IGNORE INTO cluster_evidence (cluster_id, raw_signal_id) VALUES (?, ?)",
                (cluster_id, sid),
            )
            conn.execute("UPDATE raw_signals SET status = 'CLUSTERED' WHERE id = ?", (sid,))
        conn.commit()
        return cluster_id


def get_clusters_by_status(status: str = "CLUSTERED", limit: int = 10, db_path: str | None = None) -> list[dict[str, Any]]:
    with get_conn(db_path) as conn:
        rows = conn.execute(
            "SELECT * FROM problem_clusters WHERE status = ? ORDER BY id ASC LIMIT ?",
            (status, limit),
        ).fetchall()
        return [dict(r) for r in rows]


def get_cluster_evidence(cluster_id: int, db_path: str | None = None) -> list[dict[str, Any]]:
    with get_conn(db_path) as conn:
        rows = conn.execute(
            """
            SELECT rs.*
            FROM raw_signals rs
            JOIN cluster_evidence ce ON ce.raw_signal_id = rs.id
            WHERE ce.cluster_id = ?
            """,
            (cluster_id,),
        ).fetchall()
        return [dict(r) for r in rows]


def get_matching_push_signals(keywords: list[str], limit: int = 5, db_path: str | None = None) -> list[dict[str, Any]]:
    if not keywords:
        return []
    clauses = " OR ".join("(LOWER(title) LIKE ? OR LOWER(summary) LIKE ?)" for _ in keywords)
    params: list[Any] = []
    for kw in keywords:
        like = f"%{kw.lower()}%"
        params.extend([like, like])
    params.append(limit)
    with get_conn(db_path) as conn:
        rows = conn.execute(
            f"SELECT * FROM raw_signals WHERE track = 'PUSH' AND ({clauses}) ORDER BY id DESC LIMIT ?",
            params,
        ).fetchall()
        return [dict(r) for r in rows]


def update_cluster_status(
    cluster_id: int,
    status: str,
    signal_type: str | None = None,
    db_path: str | None = None,
) -> None:
    with get_conn(db_path) as conn:
        if signal_type:
            conn.execute(
                "UPDATE problem_clusters SET status = ?, signal_type = ?, updated_at = datetime('now') WHERE id = ?",
                (status, signal_type, cluster_id),
            )
        else:
            conn.execute(
                "UPDATE problem_clusters SET status = ?, updated_at = datetime('now') WHERE id = ?",
                (status, cluster_id),
            )
        conn.commit()


def save_opportunity(opp: dict[str, Any], db_path: str | None = None) -> int:
    with get_conn(db_path) as conn:
        existing = conn.execute(
            """
            SELECT id, score_total, score_demand, score_supply_gap,
                   score_feasibility, score_research, recommended_action, brief_markdown
            FROM opportunities
            WHERE cluster_id = ?
            """,
            (opp["cluster_id"],),
        ).fetchone()
        if existing and (
            float(existing["score_total"]) == float(opp["score_total"])
            and float(existing["score_demand"]) == float(opp["score_demand"])
            and float(existing["score_supply_gap"]) == float(opp["score_supply_gap"])
            and float(existing["score_feasibility"]) == float(opp["score_feasibility"])
            and float(existing["score_research"]) == float(opp["score_research"])
            and existing["recommended_action"] == opp["recommended_action"]
            and existing["brief_markdown"] == opp["brief_markdown"]
        ):
            # Identical opportunity already stored: skip write to save microSD wear & storage
            return int(existing["id"])

        cur = conn.execute(
            """
            INSERT INTO opportunities
                (cluster_id, score_total, score_demand, score_supply_gap,
                 score_feasibility, score_research, recommended_action, brief_markdown)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(cluster_id) DO UPDATE SET
                score_total = excluded.score_total,
                score_demand = excluded.score_demand,
                score_supply_gap = excluded.score_supply_gap,
                score_feasibility = excluded.score_feasibility,
                score_research = excluded.score_research,
                recommended_action = excluded.recommended_action,
                brief_markdown = excluded.brief_markdown,
                updated_at = datetime('now')
            """,
            (
                opp["cluster_id"],
                float(opp["score_total"]),
                float(opp["score_demand"]),
                float(opp["score_supply_gap"]),
                float(opp["score_feasibility"]),
                float(opp["score_research"]),
                opp["recommended_action"],
                opp["brief_markdown"],
            ),
        )
        conn.execute(
            "UPDATE problem_clusters SET status = 'SCORED', updated_at = datetime('now') WHERE id = ?",
            (opp["cluster_id"],),
        )
        conn.commit()
        return int(cur.lastrowid)


def get_top_unnotified_opportunities(limit: int = 3, db_path: str | None = None) -> list[dict[str, Any]]:
    with get_conn(db_path) as conn:
        rows = conn.execute(
            """
            SELECT o.*, pc.title, pc.product_type, pc.signal_type, pc.market_scope,
                   pc.target_user, pc.evidence_count
            FROM opportunities o
            JOIN problem_clusters pc ON pc.id = o.cluster_id
            WHERE o.notified_telegram = 0 AND o.user_decision = 'PENDING'
            ORDER BY o.score_total DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]


def mark_opportunities_notified(opp_ids: list[int], db_path: str | None = None) -> None:
    if not opp_ids:
        return
    placeholders = ",".join("?" for _ in opp_ids)
    with get_conn(db_path) as conn:
        conn.execute(
            f"UPDATE opportunities SET notified_telegram = 1, updated_at = datetime('now') WHERE id IN ({placeholders})",
            opp_ids,
        )
        conn.commit()


def save_opportunity_deep_dive(opp_id: int, markdown: str, db_path: str | None = None) -> None:
    with get_conn(db_path) as conn:
        conn.execute(
            """
            UPDATE opportunities
            SET deep_dive_markdown = ?, deep_dive_updated_at = datetime('now'), updated_at = datetime('now')
            WHERE id = ?
            """,
            (markdown, opp_id),
        )
        conn.commit()


def set_opportunity_decision(opp_id: int, decision: str, db_path: str | None = None) -> None:
    with get_conn(db_path) as conn:
        conn.execute(
            "UPDATE opportunities SET user_decision = ?, updated_at = datetime('now') WHERE id = ?",
            (decision, opp_id),
        )
        if decision == "ARCHIVE":
            conn.execute(
                """
                UPDATE problem_clusters SET status = 'ARCHIVED', updated_at = datetime('now')
                WHERE id = (SELECT cluster_id FROM opportunities WHERE id = ?)
                """,
                (opp_id,),
            )
        conn.commit()


def get_opportunity_detail(opp_id: int, db_path: str | None = None) -> dict[str, Any] | None:
    with get_conn(db_path) as conn:
        row = conn.execute(
            """
            SELECT o.*, pc.title, pc.product_type, pc.signal_type, pc.market_scope,
                   pc.target_user, pc.willingness_to_pay_signal, pc.search_keywords, pc.evidence_count
            FROM opportunities o
            JOIN problem_clusters pc ON pc.id = o.cluster_id
            WHERE o.id = ?
            """,
            (opp_id,),
        ).fetchone()
        if not row:
            return None
        detail = dict(row)
        detail["evidence"] = get_cluster_evidence(detail["cluster_id"], db_path)
        detail["suppliers"] = get_supplier_matches(detail["cluster_id"], db_path)
        return detail


def save_supplier_matches_batch(
    cluster_id: int,
    matches: list[dict[str, Any]],
    db_path: str | None = None,
) -> int:
    if not matches:
        return 0
    with get_conn(db_path) as conn:
        for m in matches:
            conn.execute(
                """
                INSERT INTO supplier_matches
                    (cluster_id, name, region, channel, price_hint, url, gap_status, notes)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    cluster_id,
                    m["name"][:250],
                    m.get("region", "GLOBAL"),
                    m.get("channel", ""),
                    m.get("price_hint", ""),
                    m.get("url", ""),
                    m["gap_status"],
                    (m.get("notes") or "")[:1000],
                ),
            )
        conn.commit()
    return len(matches)


def replace_supplier_matches_batch(
    cluster_id: int,
    matches: list[dict[str, Any]],
    db_path: str | None = None,
) -> int:
    """Replace existing supplier_matches for a cluster (used on manual recheck)."""
    with get_conn(db_path) as conn:
        conn.execute("DELETE FROM supplier_matches WHERE cluster_id = ?", (cluster_id,))
        for m in matches:
            conn.execute(
                """
                INSERT INTO supplier_matches
                    (cluster_id, name, region, channel, price_hint, url, gap_status, notes)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    cluster_id,
                    m["name"][:250],
                    m.get("region", "GLOBAL"),
                    m.get("channel", ""),
                    m.get("price_hint", ""),
                    m.get("url", ""),
                    m["gap_status"],
                    (m.get("notes") or "")[:1000],
                ),
            )
        conn.commit()
    return len(matches)


def get_supplier_matches(cluster_id: int, db_path: str | None = None) -> list[dict[str, Any]]:
    with get_conn(db_path) as conn:
        rows = conn.execute(
            "SELECT * FROM supplier_matches WHERE cluster_id = ? ORDER BY id ASC",
            (cluster_id,),
        ).fetchall()
        return [dict(r) for r in rows]


def run_weekly_retention(days: int = 120, db_path: str | None = None) -> int:
    """Clean old IGNORED/ARCHIVED raw_signals and old audit_logs without VACUUM spikes."""
    with get_conn(db_path) as conn:
        cur = conn.execute(
            """
            DELETE FROM raw_signals
            WHERE status IN ('IGNORED', 'ARCHIVED')
              AND datetime(created_at) < datetime('now', ?)
              AND id NOT IN (SELECT raw_signal_id FROM cluster_evidence)
            """,
            (f"-{int(days)} days",),
        )
        deleted = cur.rowcount
        cur_audit = conn.execute(
            "DELETE FROM audit_logs WHERE datetime(created_at) < datetime('now', '-90 days')"
        )
        if deleted > 0 or cur_audit.rowcount > 0:
            conn.execute("PRAGMA optimize;")
        conn.commit()
        return deleted


def log_audit_event(
    worker_id: str,
    action: str,
    summary: str,
    status: str = "OK",
    details: dict[str, Any] | None = None,
    db_path: str | None = None,
) -> None:
    """Write a single concise audit event (fail-soft so logging never breaks pipeline)."""
    try:
        with get_conn(db_path) as conn:
            conn.execute(
                """
                INSERT INTO audit_logs (worker_id, action, status, summary, details_json)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    worker_id,
                    action,
                    status,
                    summary[:500],
                    json.dumps(details or {}, ensure_ascii=False)[:2000],
                ),
            )
            conn.commit()
    except Exception:
        pass


def list_audit_logs(
    worker_id: str | None = None,
    action: str | None = None,
    status: str | None = None,
    limit: int = 100,
    db_path: str | None = None,
) -> list[dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if worker_id and worker_id != "ALL":
        clauses.append("worker_id = ?")
        params.append(worker_id)
    if action and action != "ALL":
        clauses.append("action = ?")
        params.append(action)
    if status and status != "ALL":
        clauses.append("status = ?")
        params.append(status)
    where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    params.append(min(max(limit, 1), 300))
    with get_conn(db_path) as conn:
        rows = conn.execute(
            f"SELECT * FROM audit_logs {where_sql} ORDER BY id DESC LIMIT ?",
            params,
        ).fetchall()
        return [dict(r) for r in rows]


_OPP_SORT_MAP = {
    "score": "o.score_total DESC, o.id DESC",
    "newest": "o.id DESC",
    "evidence": "pc.evidence_count DESC, o.score_total DESC",
    "demand": "o.score_demand DESC, o.score_total DESC",
    "gap": "o.score_supply_gap DESC, o.score_total DESC",
}


def _build_opp_where(
    scope: str | None = None,
    product_type: str | None = None,
    status: str | None = None,
    min_score: float | None = None,
    search: str | None = None,
) -> tuple[str, list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if scope and scope != "ALL":
        clauses.append("pc.market_scope = ?")
        params.append(scope)
    if product_type and product_type != "ALL":
        clauses.append("pc.product_type = ?")
        params.append(product_type)
    if status and status != "ALL":
        clauses.append("o.user_decision = ?")
        params.append(status)
    else:
        clauses.append("o.user_decision != 'ARCHIVE'")
    if min_score is not None:
        clauses.append("o.score_total >= ?")
        params.append(float(min_score))
    clean_q = (search or "").strip()
    if clean_q:
        like = f"%{clean_q.lower()}%"
        clauses.append("(LOWER(pc.title) LIKE ? OR LOWER(pc.search_keywords) LIKE ? OR LOWER(o.brief_markdown) LIKE ?)")
        params.extend([like, like, like])
    where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    return where_sql, params


def count_opportunities(
    scope: str | None = None,
    product_type: str | None = None,
    status: str | None = None,
    min_score: float | None = None,
    search: str | None = None,
    db_path: str | None = None,
) -> int:
    where_sql, params = _build_opp_where(scope, product_type, status, min_score, search)
    with get_conn(db_path) as conn:
        row = conn.execute(
            f"""
            SELECT COUNT(*) AS cnt
            FROM opportunities o
            JOIN problem_clusters pc ON pc.id = o.cluster_id
            {where_sql}
            """,
            params,
        ).fetchone()
        return int(row["cnt"]) if row else 0


def list_opportunities(
    scope: str | None = None,
    product_type: str | None = None,
    status: str | None = None,
    min_score: float | None = None,
    search: str | None = None,
    sort: str = "score",
    limit: int = 50,
    offset: int = 0,
    db_path: str | None = None,
) -> list[dict[str, Any]]:
    where_sql, params = _build_opp_where(scope, product_type, status, min_score, search)
    order_sql = _OPP_SORT_MAP.get(sort, _OPP_SORT_MAP["score"])
    safe_limit = max(1, min(int(limit), 100))
    safe_offset = max(0, int(offset))
    params.extend([safe_limit, safe_offset])

    with get_conn(db_path) as conn:
        rows = conn.execute(
            f"""
            SELECT o.*, pc.title, pc.product_type, pc.signal_type, pc.market_scope,
                   pc.target_user, pc.evidence_count,
                   (SELECT sm.gap_status FROM supplier_matches sm WHERE sm.cluster_id = pc.id LIMIT 1) AS gap_status
            FROM opportunities o
            JOIN problem_clusters pc ON pc.id = o.cluster_id
            {where_sql}
            ORDER BY {order_sql}
            LIMIT ? OFFSET ?
            """,
            params,
        ).fetchall()
        return [dict(r) for r in rows]


def get_opportunities_for_export(
    ids: list[int] | None = None,
    scope: str | None = None,
    product_type: str | None = None,
    status: str | None = None,
    min_score: float | None = None,
    search: str | None = None,
    sort: str = "score",
    limit: int = 500,
    db_path: str | None = None,
) -> list[dict[str, Any]]:
    """Fetch opportunities with joined cluster, gap status, and compact evidence/supplier summaries for CSV export."""
    order_sql = _OPP_SORT_MAP.get(sort, _OPP_SORT_MAP["score"])
    if ids:
        clean_ids = [int(i) for i in ids[:500]]
        placeholders = ",".join("?" for _ in clean_ids)
        where_sql = f"WHERE o.id IN ({placeholders})"
        params: list[Any] = [*clean_ids, len(clean_ids)]
    else:
        where_sql, params = _build_opp_where(scope, product_type, status, min_score, search)
        params.append(max(1, min(int(limit), 500)))

    with get_conn(db_path) as conn:
        rows = conn.execute(
            f"""
            SELECT o.id, pc.title, pc.product_type, pc.market_scope, pc.signal_type,
                   pc.target_user, pc.willingness_to_pay_signal, pc.evidence_count,
                   pc.search_keywords,
                   o.score_total, o.score_demand, o.score_supply_gap,
                   o.score_feasibility, o.score_research,
                   o.recommended_action, o.user_decision, o.brief_markdown,
                   o.created_at, o.updated_at,
                   (SELECT sm.gap_status FROM supplier_matches sm WHERE sm.cluster_id = pc.id LIMIT 1) AS gap_status,
                   (SELECT GROUP_CONCAT(rs.url, ' | ')
                    FROM cluster_evidence ce
                    JOIN raw_signals rs ON rs.id = ce.raw_signal_id
                    WHERE ce.cluster_id = pc.id AND rs.url != '') AS evidence_urls,
                   (SELECT GROUP_CONCAT(sm.name, ' | ')
                    FROM supplier_matches sm
                    WHERE sm.cluster_id = pc.id) AS suppliers
            FROM opportunities o
            JOIN problem_clusters pc ON pc.id = o.cluster_id
            {where_sql}
            ORDER BY {order_sql}
            LIMIT ?
            """,
            params,
        ).fetchall()
        return [dict(r) for r in rows]


def get_topic_velocity_detail(keyword: str, db_path: str | None = None) -> dict[str, Any] | None:
    """Build a CEO-ready intelligence breakdown for a Topic Velocity keyword from real SQLite data."""
    clean_kw = (keyword or "").strip()
    if not clean_kw:
        return None
    kw_lower = clean_kw.lower()
    kw_tokens = [t for t in _normalize_text(clean_kw).split() if len(t) >= 3]

    with get_conn(db_path) as conn:
        tv_row = conn.execute(
            "SELECT * FROM topic_velocity WHERE LOWER(keyword) = ? ORDER BY growth_ratio DESC LIMIT 1",
            (kw_lower,),
        ).fetchone()
        if not tv_row:
            return None
        tv = dict(tv_row)

        recent = int(tv.get("window_90d_count") or 0)
        prev = int(tv.get("prev_90d_count") or 0)
        ratio = float(tv.get("growth_ratio") or 0.0)
        delta_abs = recent - prev
        delta_pct = round(((recent - prev) / max(prev, 1)) * 100, 1)
        if ratio >= 1.25:
            momentum = "RISING"
        elif ratio >= 1.05:
            momentum = "GROWING"
        elif ratio >= 0.95:
            momentum = "STABLE"
        else:
            momentum = "COOLING"

        # Gather real PUSH papers matching this topic
        push_rows = conn.execute(
            """
            SELECT id, source, title, summary, url, metadata_json, created_at
            FROM raw_signals
            WHERE track = 'PUSH'
            ORDER BY id DESC
            LIMIT 600
            """
        ).fetchall()

        matched_papers: list[dict[str, Any]] = []
        sources_breakdown: dict[str, int] = {}
        kw_counts: dict[str, int] = {}
        total_citations = 0

        for r in push_rows:
            try:
                meta = json.loads(r["metadata_json"] or "{}")
            except Exception:
                meta = {}
            topic_meta = str(meta.get("topic") or "").strip().lower()
            title_l = (r["title"] or "").lower()
            is_match = (topic_meta == kw_lower) or (kw_lower in title_l)
            if not is_match and len(kw_tokens) >= 2:
                hits = sum(1 for tok in kw_tokens if tok in title_l)
                is_match = hits >= min(2, len(kw_tokens))
            if not is_match:
                continue

            src = r["source"]
            sources_breakdown[src] = sources_breakdown.get(src, 0) + 1
            cites = int(
                meta.get("cited_by_count")
                or meta.get("citation_count")
                or meta.get("is_referenced_by_count")
                or 0
            )
            total_citations += cites
            applied = meta.get("applied_keywords") or []
            if isinstance(applied, list):
                for ak in applied:
                    ak_s = str(ak).strip().lower()
                    if ak_s:
                        kw_counts[ak_s] = kw_counts.get(ak_s, 0) + 1

            pub_date = str(meta.get("publication_date") or meta.get("published") or r["created_at"] or "")[:10]
            matched_papers.append(
                {
                    "id": r["id"],
                    "source": src,
                    "title": r["title"],
                    "url": r["url"] or "",
                    "summary": (r["summary"] or "")[:280],
                    "published": pub_date,
                    "citations": cites,
                    "applied_keywords": applied[:6] if isinstance(applied, list) else [],
                }
            )

        matched_papers.sort(key=lambda p: (p["citations"], p["published"]), reverse=True)
        top_applied = [
            {"keyword": k, "count": v}
            for k, v in sorted(kw_counts.items(), key=lambda x: x[1], reverse=True)[:10]
        ]

        # Cross-reference PULL signals (complaints / tenders) for market convergence check
        pull_rows = conn.execute(
            """
            SELECT id, source, region, title, url, created_at
            FROM raw_signals
            WHERE track = 'PULL'
            ORDER BY id DESC
            LIMIT 600
            """
        ).fetchall()
        pull_matches: list[dict[str, Any]] = []
        min_hits = 2 if len(kw_tokens) >= 2 else 1
        for r in pull_rows:
            text_l = (r["title"] or "").lower()
            if kw_lower in text_l or (kw_tokens and sum(1 for tok in kw_tokens if tok in text_l) >= min_hits):
                pull_matches.append(
                    {
                        "id": r["id"],
                        "source": r["source"],
                        "region": r["region"],
                        "title": r["title"],
                        "url": r["url"] or "",
                    }
                )

        # Cross-reference existing Opportunities
        opp_rows = conn.execute(
            """
            SELECT o.id, pc.title, pc.product_type, pc.market_scope, pc.search_keywords,
                   o.score_total, o.user_decision
            FROM opportunities o
            JOIN problem_clusters pc ON pc.id = o.cluster_id
            ORDER BY o.score_total DESC
            LIMIT 200
            """
        ).fetchall()
        related_opps: list[dict[str, Any]] = []
        for r in opp_rows:
            blob = f"{r['title']} {r['search_keywords']}".lower()
            if kw_lower in blob or (kw_tokens and sum(1 for tok in kw_tokens if tok in blob) >= min_hits):
                related_opps.append(
                    {
                        "id": r["id"],
                        "title": r["title"],
                        "product_type": r["product_type"],
                        "market_scope": r["market_scope"],
                        "score_total": r["score_total"],
                        "user_decision": r["user_decision"],
                    }
                )

        is_focus = conn.execute(
            "SELECT 1 FROM custom_topics WHERE LOWER(topic) = ? LIMIT 1",
            (kw_lower,),
        ).fetchone() is not None

        # Honest CEO takeaway signal derived strictly from real DB counts
        if len(pull_matches) > 0 and ratio >= 1.05:
            ceo_signal = "CONVERGENCE_POTENTIAL"
            ceo_note = "Riset bertumbuh dan sudah ada sinyal keluhan/permintaan pasar (PULL) yang bersinggungan — layak didalami ke Focus Topic atau Opportunity."
        elif len(related_opps) > 0:
            ceo_signal = "TRACKED_IN_PIPELINE"
            ceo_note = "Topik ini sudah terhubung dengan peluang yang ada di Meja CEO."
        elif ratio >= 1.05:
            ceo_signal = "EARLY_TECH_PUSH"
            ceo_note = "Momentum riset naik, tetapi belum banyak keluhan pasar langsung di database — cocok dipantau sebagai radar inovasi lebih awal."
        else:
            ceo_signal = "WATCHLIST"
            ceo_note = "Pertumbuhan paper relatif stabil/melandai; fokuskan energi ke topik yang lebih kuat atau gabungkan dengan Focus Topic spesifik."

        return {
            **tv,
            "delta_abs": delta_abs,
            "delta_pct": delta_pct,
            "momentum": momentum,
            "papers_stored": len(matched_papers),
            "sources_breakdown": sources_breakdown,
            "total_citations": total_citations,
            "top_applied_keywords": top_applied,
            "top_papers": matched_papers[:12],
            "market_pull_count": len(pull_matches),
            "sample_pull_signals": pull_matches[:5],
            "related_opportunities": related_opps[:6],
            "is_focus_topic": is_focus,
            "ceo_signal": ceo_signal,
            "ceo_note": ceo_note,
        }


def get_topic_velocity_overview(limit: int = 200, db_path: str | None = None) -> dict[str, Any]:
    """Global Tech-Push Radar overview dashboard built strictly from real SQLite data."""
    with get_conn(db_path) as conn:
        tv_rows = [
            dict(r)
            for r in conn.execute(
                """
                SELECT * FROM topic_velocity
                ORDER BY growth_ratio DESC, window_90d_count DESC
                LIMIT ?
                """,
                (max(1, min(int(limit), 500)),),
            ).fetchall()
        ]
        push_rows = conn.execute(
            "SELECT id, source, title, metadata_json FROM raw_signals WHERE track = 'PUSH' ORDER BY id DESC LIMIT 1000"
        ).fetchall()
        pull_rows = conn.execute(
            "SELECT id, title FROM raw_signals WHERE track = 'PULL' ORDER BY id DESC LIMIT 1000"
        ).fetchall()
        opp_rows = conn.execute(
            """
            SELECT o.id, pc.title, pc.search_keywords
            FROM opportunities o
            JOIN problem_clusters pc ON pc.id = o.cluster_id
            LIMIT 300
            """
        ).fetchall()
        focus_set = {
            (r["topic"] or "").strip().lower()
            for r in conn.execute("SELECT topic FROM custom_topics").fetchall()
        }

    # Global paper source & applied-tech keyword aggregation
    global_sources: dict[str, int] = {}
    global_kw_counts: dict[str, int] = {}
    parsed_push: list[tuple[str, str, str, int]] = []
    total_citations = 0

    for r in push_rows:
        src = r["source"]
        global_sources[src] = global_sources.get(src, 0) + 1
        try:
            meta = json.loads(r["metadata_json"] or "{}")
        except Exception:
            meta = {}
        topic_meta = str(meta.get("topic") or "").strip().lower()
        cites = int(
            meta.get("cited_by_count")
            or meta.get("citation_count")
            or meta.get("is_referenced_by_count")
            or 0
        )
        total_citations += cites
        applied = meta.get("applied_keywords") or []
        if isinstance(applied, list):
            for ak in applied:
                ak_s = str(ak).strip().lower()
                if ak_s:
                    global_kw_counts[ak_s] = global_kw_counts.get(ak_s, 0) + 1
        parsed_push.append((topic_meta, (r["title"] or "").lower(), src, cites))

    pull_titles = [(r["title"] or "").lower() for r in pull_rows]
    opp_blobs = [f"{r['title']} {r['search_keywords']}".lower() for r in opp_rows]

    items: list[dict[str, Any]] = []
    signal_counts: dict[str, int] = {
        "CONVERGENCE_POTENTIAL": 0,
        "TRACKED_IN_PIPELINE": 0,
        "EARLY_TECH_PUSH": 0,
        "WATCHLIST": 0,
    }
    momentum_counts: dict[str, int] = {"RISING": 0, "GROWING": 0, "STABLE": 0, "COOLING": 0}
    total_ratio = 0.0

    for tv in tv_rows:
        kw = tv["keyword"]
        kw_l = kw.lower()
        kw_tokens = [t for t in _normalize_text(kw).split() if len(t) >= 3]
        recent = int(tv.get("window_90d_count") or 0)
        prev = int(tv.get("prev_90d_count") or 0)
        ratio = float(tv.get("growth_ratio") or 0.0)
        total_ratio += ratio
        delta_pct = round(((recent - prev) / max(prev, 1)) * 100, 1)
        if ratio >= 1.25:
            momentum = "RISING"
        elif ratio >= 1.05:
            momentum = "GROWING"
        elif ratio >= 0.95:
            momentum = "STABLE"
        else:
            momentum = "COOLING"
        momentum_counts[momentum] += 1

        min_hits = 2 if len(kw_tokens) >= 2 else 1
        papers_cnt = 0
        cites_cnt = 0
        for topic_meta, title_l, _src, cites in parsed_push:
            is_m = (topic_meta == kw_l) or (kw_l in title_l)
            if not is_m and len(kw_tokens) >= 2:
                is_m = sum(1 for tok in kw_tokens if tok in title_l) >= min_hits
            if is_m:
                papers_cnt += 1
                cites_cnt += cites

        pull_cnt = sum(
            1
            for tl in pull_titles
            if kw_l in tl or (kw_tokens and sum(1 for tok in kw_tokens if tok in tl) >= min_hits)
        )
        opp_cnt = sum(
            1
            for ob in opp_blobs
            if kw_l in ob or (kw_tokens and sum(1 for tok in kw_tokens if tok in ob) >= min_hits)
        )

        if pull_cnt > 0 and ratio >= 1.05:
            ceo_signal = "CONVERGENCE_POTENTIAL"
        elif opp_cnt > 0:
            ceo_signal = "TRACKED_IN_PIPELINE"
        elif ratio >= 1.05:
            ceo_signal = "EARLY_TECH_PUSH"
        else:
            ceo_signal = "WATCHLIST"
        signal_counts[ceo_signal] += 1

        items.append(
            {
                **tv,
                "delta_abs": recent - prev,
                "delta_pct": delta_pct,
                "momentum": momentum,
                "papers_stored": papers_cnt,
                "citations": cites_cnt,
                "market_pull_count": pull_cnt,
                "related_opp_count": opp_cnt,
                "ceo_signal": ceo_signal,
                "is_focus_topic": kw_l in focus_set,
            }
        )

    avg_ratio = round(total_ratio / len(tv_rows), 2) if tv_rows else 0.0
    top_applied = [
        {"keyword": k, "count": v}
        for k, v in sorted(global_kw_counts.items(), key=lambda x: x[1], reverse=True)[:12]
    ]

    return {
        "summary": {
            "total_topics": len(tv_rows),
            "avg_growth_ratio": avg_ratio,
            "total_papers_stored": len(push_rows),
            "total_citations": total_citations,
            "total_pull_signals": len(pull_rows),
            "sources_breakdown": global_sources,
            "top_applied_keywords": top_applied,
            "signal_counts": signal_counts,
            "momentum_counts": momentum_counts,
        },
        "items": items,
    }


def list_topic_velocity(limit: int = 20, db_path: str | None = None) -> list[dict[str, Any]]:
    with get_conn(db_path) as conn:
        rows = conn.execute(
            """
            SELECT keyword, source, window_90d_count, prev_90d_count, growth_ratio, updated_at
            FROM topic_velocity
            ORDER BY growth_ratio DESC, window_90d_count DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]


def create_custom_topic(
    topic: str,
    search_queries: list[str],
    db_path: str | None = None,
) -> dict[str, Any]:
    clean = topic.strip()
    queries_json = json.dumps(search_queries, ensure_ascii=False)
    with get_conn(db_path) as conn:
        conn.execute(
            """
            INSERT INTO custom_topics (topic, search_queries, status)
            VALUES (?, ?, 'ACTIVE')
            ON CONFLICT(topic) DO UPDATE SET
                search_queries = excluded.search_queries,
                status = 'ACTIVE'
            """,
            (clean, queries_json),
        )
        conn.commit()
        row = conn.execute("SELECT * FROM custom_topics WHERE topic = ?", (clean,)).fetchone()
        return dict(row)


def list_custom_topics(active_only: bool = False, db_path: str | None = None) -> list[dict[str, Any]]:
    with get_conn(db_path) as conn:
        if active_only:
            rows = conn.execute(
                "SELECT * FROM custom_topics WHERE status = 'ACTIVE' ORDER BY id DESC"
            ).fetchall()
        else:
            rows = conn.execute("SELECT * FROM custom_topics ORDER BY id DESC").fetchall()
        result: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            try:
                d["queries"] = json.loads(d.get("search_queries") or "[]")
            except Exception:
                d["queries"] = [d["topic"]]
            result.append(d)
        return result


def get_custom_topic(topic_id: int, db_path: str | None = None) -> dict[str, Any] | None:
    with get_conn(db_path) as conn:
        row = conn.execute("SELECT * FROM custom_topics WHERE id = ?", (topic_id,)).fetchone()
        if not row:
            return None
        d = dict(row)
        try:
            d["queries"] = json.loads(d.get("search_queries") or "[]")
        except Exception:
            d["queries"] = [d["topic"]]
        return d


def set_custom_topic_status(topic_id: int, status: str, db_path: str | None = None) -> None:
    with get_conn(db_path) as conn:
        conn.execute("UPDATE custom_topics SET status = ? WHERE id = ?", (status, topic_id))
        conn.commit()


def mark_custom_topic_run(topic_id: int, db_path: str | None = None) -> None:
    with get_conn(db_path) as conn:
        conn.execute("UPDATE custom_topics SET last_run_at = datetime('now') WHERE id = ?", (topic_id,))
        conn.commit()


def delete_custom_topic(topic_id: int, db_path: str | None = None) -> None:
    with get_conn(db_path) as conn:
        conn.execute("DELETE FROM custom_topics WHERE id = ?", (topic_id,))
        conn.commit()


def insert_content_assets_batch(assets: list[dict[str, Any]], db_path: str | None = None) -> list[int]:
    if not assets:
        return []
    ids: list[int] = []
    with get_conn(db_path) as conn:
        for a in assets:
            cur = conn.execute(
                """
                INSERT INTO content_assets
                    (opportunity_id, asset_type, channel, language, title, body_markdown, target_url, status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    a.get("opportunity_id"),
                    a["asset_type"],
                    a["channel"],
                    a.get("language", "ID"),
                    (a.get("title") or "")[:250],
                    a["body_markdown"],
                    a.get("target_url") or "",
                    a.get("status", "DRAFT"),
                ),
            )
            ids.append(int(cur.lastrowid))
        conn.commit()
    return ids


def list_content_assets(
    opportunity_id: int | None = None,
    channel: str | None = None,
    status: str | None = None,
    limit: int = 60,
    db_path: str | None = None,
) -> list[dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if opportunity_id is not None:
        clauses.append("ca.opportunity_id = ?")
        params.append(int(opportunity_id))
    if channel and channel != "ALL":
        clauses.append("ca.channel = ?")
        params.append(channel)
    if status and status != "ALL":
        clauses.append("ca.status = ?")
        params.append(status)
    else:
        clauses.append("ca.status != 'SKIPPED'")

    where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    params.append(limit)
    with get_conn(db_path) as conn:
        rows = conn.execute(
            f"""
            SELECT ca.*, pc.title AS opportunity_title
            FROM content_assets ca
            LEFT JOIN opportunities o ON o.id = ca.opportunity_id
            LEFT JOIN problem_clusters pc ON pc.id = o.cluster_id
            {where_sql}
            ORDER BY ca.id DESC
            LIMIT ?
            """,
            params,
        ).fetchall()
        return [dict(r) for r in rows]


def get_content_asset(asset_id: int, db_path: str | None = None) -> dict[str, Any] | None:
    with get_conn(db_path) as conn:
        row = conn.execute("SELECT * FROM content_assets WHERE id = ?", (asset_id,)).fetchone()
        return dict(row) if row else None


def update_content_asset(
    asset_id: int,
    status: str | None = None,
    body_markdown: str | None = None,
    title: str | None = None,
    db_path: str | None = None,
) -> None:
    sets: list[str] = ["updated_at = datetime('now')"]
    params: list[Any] = []
    if status is not None:
        sets.append("status = ?")
        params.append(status)
        if status == "PUBLISHED":
            sets.append("published_at = datetime('now')")
    if body_markdown is not None:
        sets.append("body_markdown = ?")
        params.append(body_markdown)
    if title is not None:
        sets.append("title = ?")
        params.append(title[:250])
    params.append(asset_id)
    with get_conn(db_path) as conn:
        conn.execute(f"UPDATE content_assets SET {', '.join(sets)} WHERE id = ?", params)
        conn.commit()


def count_today_content_assets(channel: str, statuses: tuple[str, ...] | None = None, db_path: str | None = None) -> int:
    with get_conn(db_path) as conn:
        if statuses:
            ph = ",".join("?" for _ in statuses)
            row = conn.execute(
                f"""
                SELECT COUNT(*) AS cnt FROM content_assets
                WHERE channel = ? AND status IN ({ph}) AND date(created_at) = date('now')
                """,
                [channel, *statuses],
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM content_assets WHERE channel = ? AND date(created_at) = date('now')",
                (channel,),
            ).fetchone()
        return int(row["cnt"]) if row else 0


def get_existing_sniper_urls(db_path: str | None = None) -> set[str]:
    with get_conn(db_path) as conn:
        rows = conn.execute(
            "SELECT target_url FROM content_assets WHERE channel = 'sniper_reply' AND target_url != ''"
        ).fetchall()
        return {r["target_url"] for r in rows}


def get_trojan_horse_stats(db_path: str | None = None) -> dict[str, Any]:
    with get_conn(db_path) as conn:
        total_signals = conn.execute("SELECT COUNT(*) AS c FROM raw_signals").fetchone()["c"]
        pull_signals = conn.execute("SELECT COUNT(*) AS c FROM raw_signals WHERE track = 'PULL'").fetchone()["c"]
        push_signals = conn.execute("SELECT COUNT(*) AS c FROM raw_signals WHERE track = 'PUSH'").fetchone()["c"]
        clusters = conn.execute("SELECT COUNT(*) AS c FROM problem_clusters").fetchone()["c"]
        convergence = conn.execute(
            "SELECT COUNT(*) AS c FROM problem_clusters WHERE signal_type = 'CONVERGENCE'"
        ).fetchone()["c"]
        top_opps = conn.execute(
            """
            SELECT pc.title, pc.product_type, pc.market_scope, o.score_total,
                   (SELECT sm.gap_status FROM supplier_matches sm WHERE sm.cluster_id = pc.id LIMIT 1) AS gap_status
            FROM opportunities o
            JOIN problem_clusters pc ON pc.id = o.cluster_id
            WHERE o.user_decision != 'ARCHIVE'
            ORDER BY o.score_total DESC
            LIMIT 3
            """
        ).fetchall()
        return {
            "total_signals": int(total_signals),
            "pull_signals": int(pull_signals),
            "push_signals": int(push_signals),
            "total_clusters": int(clusters),
            "convergence_clusters": int(convergence),
            "top_opportunities": [dict(r) for r in top_opps],
        }


def upsert_smoke_test(
    opportunity_id: int,
    cta_url: str = "",
    goal_signups: int = 50,
    deadline_days: int = 7,
    db_path: str | None = None,
) -> dict[str, Any]:
    with get_conn(db_path) as conn:
        conn.execute(
            """
            INSERT INTO smoke_tests (opportunity_id, cta_url, goal_signups, deadline_at, status)
            VALUES (?, ?, ?, datetime('now', ?), 'RUNNING')
            ON CONFLICT(opportunity_id) DO UPDATE SET
                cta_url = CASE WHEN excluded.cta_url != '' THEN excluded.cta_url ELSE smoke_tests.cta_url END,
                goal_signups = excluded.goal_signups,
                updated_at = datetime('now')
            """,
            (opportunity_id, cta_url, int(goal_signups), f"+{int(deadline_days)} days"),
        )
        conn.commit()
        row = conn.execute("SELECT * FROM smoke_tests WHERE opportunity_id = ?", (opportunity_id,)).fetchone()
        return dict(row)


def list_smoke_tests(db_path: str | None = None) -> list[dict[str, Any]]:
    with get_conn(db_path) as conn:
        rows = conn.execute(
            """
            SELECT st.*, pc.title AS opportunity_title, o.score_total
            FROM smoke_tests st
            JOIN opportunities o ON o.id = st.opportunity_id
            JOIN problem_clusters pc ON pc.id = o.cluster_id
            ORDER BY st.id DESC
            """
        ).fetchall()
        return [dict(r) for r in rows]


def list_approved_threads_assets(limit: int = 2, db_path: str | None = None) -> list[dict[str, Any]]:
    with get_conn(db_path) as conn:
        rows = conn.execute(
            """
            SELECT * FROM content_assets
            WHERE channel = 'threads' AND status = 'APPROVED'
            ORDER BY id ASC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]


def mark_content_asset_published(
    asset_id: int,
    external_post_id: str,
    db_path: str | None = None,
) -> None:
    with get_conn(db_path) as conn:
        conn.execute(
            """
            UPDATE content_assets
            SET status = 'PUBLISHED',
                external_post_id = ?,
                published_at = datetime('now'),
                updated_at = datetime('now')
            WHERE id = ?
            """,
            (external_post_id, asset_id),
        )
        conn.commit()


def list_published_threads_with_id(limit: int = 15, db_path: str | None = None) -> list[dict[str, Any]]:
    with get_conn(db_path) as conn:
        rows = conn.execute(
            """
            SELECT * FROM content_assets
            WHERE channel = 'threads'
              AND status = 'PUBLISHED'
              AND external_post_id IS NOT NULL
              AND external_post_id != ''
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]


def update_content_asset_metrics(
    asset_id: int,
    metrics: dict[str, Any],
    db_path: str | None = None,
) -> None:
    with get_conn(db_path) as conn:
        conn.execute(
            "UPDATE content_assets SET metrics_json = ?, updated_at = datetime('now') WHERE id = ?",
            (json.dumps(metrics, ensure_ascii=False), asset_id),
        )
        conn.commit()


def get_top_performing_hooks(limit: int = 3, db_path: str | None = None) -> list[dict[str, Any]]:
    with get_conn(db_path) as conn:
        rows = conn.execute(
            """
            SELECT title, channel, language, body_markdown, metrics_json
            FROM content_assets
            WHERE status = 'PUBLISHED' AND metrics_json IS NOT NULL AND metrics_json != '{}'
            ORDER BY id DESC
            LIMIT 30
            """
        ).fetchall()
    scored: list[tuple[int, dict[str, Any]]] = []
    for r in rows:
        try:
            m = json.loads(r["metrics_json"] or "{}")
        except Exception:
            continue
        engagement = int(m.get("likes", 0)) + int(m.get("replies", 0)) * 2 + int(m.get("reposts", 0)) * 2
        if engagement <= 0:
            continue
        hook = (r["body_markdown"] or "").split("\n")[0][:180]
        scored.append((engagement, {"hook": hook, "channel": r["channel"], "language": r["language"], "metrics": m}))
    scored.sort(key=lambda x: x[0], reverse=True)
    return [item for _, item in scored[:limit]]
