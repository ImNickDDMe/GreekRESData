"""enable timescaledb extension

Revision ID: 0003_enable_timescaledb
Revises: 0002_add_pv_plants_h3_columns
Create Date: 2026-11-22 10:30:00.000000

"""
from typing import Sequence, Union

from alembic import op


# revision identifiers, used by Alembic.
revision: str = "0003_enable_timescaledb"
down_revision: Union[str, Sequence[str], None] = "0002_add_pv_plants_h3_columns"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Enable the timescaledb extension for time-series hypertables."""
    op.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")


def downgrade() -> None:
    """Downgrade schema."""
    # The timescaledb extension is intentionally left installed to match
    # 0001_create_pv_plants (postgis) and 0002_create_pv_plants_pvgis_mv (h3).
    pass
