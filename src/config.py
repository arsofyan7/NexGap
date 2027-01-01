import os
from dataclasses import dataclass, field
from dotenv import load_dotenv

load_dotenv()

PAIN_KEYWORDS_ID = [
    "susah cari",
    "belum ada",
    "kenapa nggak ada",
    "terlalu mahal",
    "alternatif",
    "masih manual",
    "sering error",
    "stok kosong",
    "ada yang jual",
    "rekomendasi supplier",
    "susah banget",
    "ribet",
]

PAIN_KEYWORDS_EN = [
    "i wish there was",
    "looking for",
    "alternative to",
    "too expensive",
    "still manual",
    "hard to find",
    "broken",
    "need a tool",
    "any supplier",
    "why is there no",
    "frustrated with",
    "feature request",
]

APPLIED_TECH_KEYWORDS = [
    "low-cost",
    "prototype",
    "open-source",
    "portable",
    "edge",
    "industrial",
    "scalable",
    "real-time",
    "field-tested",
    "cost-effective",
]

DEFAULT_SUBREDDITS = [
    "indonesia",
    "SaaS",
    "entrepreneur",
    "DIY",
    "manufacturing",
    "smallbusiness",
]

DEFAULT_HN_QUERIES = [
    "Ask HN looking for",
    "I wish there was",
    "alternative to",
    "too expensive",
]

DEFAULT_GITHUB_REPOS_QUERIES = [
    "is:issue is:open label:\"feature request\" reactions:>10",
    "is:issue is:open \"alternative to\" reactions:>5",
]

DEFAULT_PAPER_TOPICS = [
    "low-cost edge sensor",
    "portable industrial prototype",
    "open-source automation",
    "agricultural iot low-cost",
    "compact water quality sensor",
]


@dataclass(frozen=True)
class Config:
    db_path: str = os.getenv("DB_PATH", "data/nexgap.db")

    # LLM Router
    gemini_api_key: str = os.getenv("GEMINI_API_KEY", "")
    gemini_model: str = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
    gemini_fallback_model: str = os.getenv("GEMINI_FALLBACK_MODEL", "gemma-4-31b-it")

    groq_api_key: str = os.getenv("GROQ_API_KEY", "")
    groq_model: str = os.getenv("GROQ_MODEL", "openai/gpt-oss-120b")

    openrouter_api_key: str = os.getenv("OPENROUTER_API_KEY", "")
    openrouter_model: str = os.getenv("OPENROUTER_MODEL", "nvidia/nemotron-3.5-lightning:free")

    # Telegram
    telegram_bot_token: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
    telegram_chat_id: str = os.getenv("TELEGRAM_CHAT_ID", "")

    # Optional API tokens
    github_token: str = os.getenv("GITHUB_TOKEN", "")
    tavily_api_key: str = os.getenv("TAVILY_API_KEY", "")
    openalex_email: str = os.getenv("OPENALEX_EMAIL", "")
    youtube_api_key: str = os.getenv("YOUTUBE_API_KEY", "")
    threads_access_token: str = os.getenv("THREADS_ACCESS_TOKEN", "")
    threads_user_id: str = os.getenv("THREADS_USER_ID", "")
    threads_token_issued_at: str = os.getenv("THREADS_TOKEN_ISSUED_AT", "")
    sam_gov_api_key: str = os.getenv("SAM_GOV_API_KEY", "")
    semantic_scholar_api_key: str = os.getenv("SEMANTIC_SCHOLAR_API_KEY", "")

    # Scheduler intervals
    ingest_social_hours: int = int(os.getenv("INGEST_SOCIAL_HOURS", "12"))
    ingest_tenders_hours: int = int(os.getenv("INGEST_TENDERS_HOURS", "72"))
    ingest_arxiv_hours: int = int(os.getenv("INGEST_ARXIV_HOURS", "72"))
    ingest_openalex_hours: int = int(os.getenv("INGEST_OPENALEX_HOURS", "168"))
    analyze_hours: int = int(os.getenv("ANALYZE_HOURS", "6"))
    threads_publish_hours: int = int(os.getenv("THREADS_PUBLISH_HOURS", "4"))
    retention_days: int = int(os.getenv("RETENTION_DAYS", "120"))
    digest_hour_wib: int = int(os.getenv("DIGEST_HOUR_WIB", "8"))
    web_port: int = int(os.getenv("WEB_PORT", "8088"))

    # Keywords & sources
    pain_keywords_id: list[str] = field(default_factory=lambda: list(PAIN_KEYWORDS_ID))
    pain_keywords_en: list[str] = field(default_factory=lambda: list(PAIN_KEYWORDS_EN))
    applied_tech_keywords: list[str] = field(default_factory=lambda: list(APPLIED_TECH_KEYWORDS))
    subreddits: list[str] = field(default_factory=lambda: list(DEFAULT_SUBREDDITS))
    hn_queries: list[str] = field(default_factory=lambda: list(DEFAULT_HN_QUERIES))
    github_queries: list[str] = field(default_factory=lambda: list(DEFAULT_GITHUB_REPOS_QUERIES))
    paper_topics: list[str] = field(default_factory=lambda: list(DEFAULT_PAPER_TOPICS))


settings = Config()
