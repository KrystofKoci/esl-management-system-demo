"""
OPS-2: perzistentní evidence běhů periodických (Celery beat) tasků.

Jeden řádek na task_name (ne historie) — upsertuje ho společný Celery signal
hook (app/core/celery_observability.py) pro každý task, který je v
`celery_app.conf.beat_schedule`. Business logika tasků se nemění.
Není tenant-scoped (provozní metadata procesu, žádná tenant business data).
"""
from datetime import datetime

from sqlalchemy import DateTime, Integer, String, Text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base


class PeriodicTaskRun(Base):
    __tablename__ = "periodic_task_runs"

    task_name: Mapped[str] = mapped_column(String(255), primary_key=True)
    last_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_succeeded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_failed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_result: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    last_duration_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)
    hostname: Mapped[str | None] = mapped_column(String(255), nullable=True)
    last_task_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    # PERF-2A (migrace d1e2f3a4b5c6): běh přeskočený overlap lockem (nebo nedostupným lockem) —
    # NIKDY nemění last_succeeded_at/last_result, takže přeskoky nemaskují zaseknutý poll.
    last_skipped_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_skip_reason: Mapped[str | None] = mapped_column(String(64), nullable=True)
