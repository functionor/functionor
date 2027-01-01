"""job search indexes: jobs.current_version_id and the range-overlap expressions

The search endpoints filter ``job_versions`` through its indexes and then join each matching current version back
to its job; ``ix_jobs_current_version`` makes that join an index lookup instead of a scan of ``jobs``. Salary and
experience filters match ranges that overlap the requested range, written with ``coalesce`` so that a job that
states only one bound still matches; the four expression indexes serve exactly those expressions (design.md
section 13, Search filters). No table is added: the schema keeps 19 tables.

Revision ID: 0002
Revises: 0001
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

EXPRESSIONS = {
    "ix_job_versions_salary_upper": "coalesce(salary_max, salary_min)",
    "ix_job_versions_salary_lower": "coalesce(salary_min, salary_max)",
    "ix_job_versions_experience_upper": "coalesce(experience_max_years, experience_min_years)",
    "ix_job_versions_experience_lower": "coalesce(experience_min_years, experience_max_years)",
}


def upgrade() -> None:
    op.create_index("ix_jobs_current_version", "jobs", ["current_version_id"])
    for name, expression in EXPRESSIONS.items():
        op.execute(f"CREATE INDEX {name} ON job_versions (({expression}))")


def downgrade() -> None:
    for name in EXPRESSIONS:
        op.execute(f"DROP INDEX IF EXISTS {name}")
    op.drop_index("ix_jobs_current_version", table_name="jobs")
