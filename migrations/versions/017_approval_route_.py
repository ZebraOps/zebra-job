"""baseline: 017_approval_route.sql（原样执行 sql/017_approval_route.sql）

Revision ID: '017_approval_route'
Revises: '005_approval_escalation'
"""
from __future__ import annotations
import pathlib
from alembic import op

revision = '017_approval_route'
down_revision = '005_approval_escalation'
branch_labels = None
depends_on = None

_SQL = pathlib.Path(__file__).resolve().parent / '../../sql/017_approval_route.sql'


def upgrade() -> None:
    op.execute(_SQL.read_text(encoding="utf-8"))


def downgrade() -> None:
    # baseline 转换：回退按需手写
    pass
