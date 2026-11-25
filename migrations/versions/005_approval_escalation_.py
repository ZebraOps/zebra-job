"""baseline: 005_approval_escalation.sql（原样执行 sql/005_approval_escalation.sql）

Revision ID: '005_approval_escalation'
Revises: '004_multiapproval'
"""
from __future__ import annotations
import pathlib
from alembic import op

revision = '005_approval_escalation'
down_revision = '004_multiapproval'
branch_labels = None
depends_on = None

_SQL = pathlib.Path(__file__).resolve().parent / '../../sql/005_approval_escalation.sql'


def upgrade() -> None:
    op.execute(_SQL.read_text(encoding="utf-8"))


def downgrade() -> None:
    # baseline 转换：回退按需手写
    pass
