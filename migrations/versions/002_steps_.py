"""baseline: 002_steps.sql（原样执行 sql/002_steps.sql）

Revision ID: '002_steps'
Revises: '001_init'
"""
from __future__ import annotations
import pathlib
from alembic import op

revision = '002_steps'
down_revision = '001_init'
branch_labels = None
depends_on = None

_SQL = pathlib.Path(__file__).resolve().parent / '../../sql/002_steps.sql'


def upgrade() -> None:
    op.execute(_SQL.read_text(encoding="utf-8"))


def downgrade() -> None:
    # baseline 转换：回退按需手写
    pass
