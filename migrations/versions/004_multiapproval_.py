"""baseline: 004_multiapproval.sql（原样执行 sql/004_multiapproval.sql）

Revision ID: '004_multiapproval'
Revises: '003_approvals'
"""
from __future__ import annotations
import pathlib
from alembic import op

revision = '004_multiapproval'
down_revision = '003_approvals'
branch_labels = None
depends_on = None

_SQL = pathlib.Path(__file__).resolve().parent / '../../sql/004_multiapproval.sql'


def upgrade() -> None:
    op.execute(_SQL.read_text(encoding="utf-8"))


def downgrade() -> None:
    # baseline 转换：回退按需手写
    pass
