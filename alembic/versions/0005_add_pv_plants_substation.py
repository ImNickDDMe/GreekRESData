"""add substation column to pv_plants

Revision ID: 0005_add_pv_plants_substation
Revises: 0004_create_pvgis_hourly
Create Date: 2026-11-29 18:14:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "0005_add_pv_plants_substation"
down_revision: Union[str, Sequence[str], None] = "0004_create_pvgis_hourly"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add DEDDIE substation column and index to pv_plants."""
    op.add_column(
        "pv_plants",
        sa.Column(
            "substation",
            sa.String(),
            nullable=True,
            comment="Connected HV/MV substation from DEDDIE (Υποσταθμός ΥΤ / ΜΤ)",
        ),
    )
    op.create_index("ix_pv_plants_substation", "pv_plants", ["substation"], unique=False)


def downgrade() -> None:
    """Drop substation index and column from pv_plants."""
    op.drop_index("ix_pv_plants_substation", table_name="pv_plants")
    op.drop_column("pv_plants", "substation")
