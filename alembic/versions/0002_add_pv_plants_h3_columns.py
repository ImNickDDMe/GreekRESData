"""add stored generated H3 res-7 index and cell centroid columns to pv_plants

Revision ID: 0002_add_pv_plants_h3_columns
Revises: 0001_create_pv_plants
Create Date: 2026-11-22 21:15:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from geoalchemy2 import Geometry

from GreekRESData.models import H3Index


# revision identifiers, used by Alembic.
revision: str = "0002_add_pv_plants_h3_columns"
down_revision: Union[str, Sequence[str], None] = "0001_create_pv_plants"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_H3_RES7_EXPR = (
    "public.h3_lat_lng_to_cell("
    "point(ST_X(ST_Centroid(ST_MakeValid(geom))), ST_Y(ST_Centroid(ST_MakeValid(geom)))), "
    "7)"
)
_H3_CENTROID_EXPR = (
    "ST_SetSRID(ST_MakePoint("
    f"(public.h3_cell_to_lat_lng({_H3_RES7_EXPR}))[0], "
    f"(public.h3_cell_to_lat_lng({_H3_RES7_EXPR}))[1]"
    "), 4326)"
)


def upgrade() -> None:
    """Enable H3 extensions and add stored generated H3 columns to pv_plants."""
    op.execute("CREATE EXTENSION IF NOT EXISTS h3")
    op.execute("CREATE EXTENSION IF NOT EXISTS h3_postgis CASCADE")

    op.add_column(
        "pv_plants",
        sa.Column(
            "h3_res7",
            H3Index(),
            sa.Computed(_H3_RES7_EXPR, persisted=True),
            nullable=True,
            comment="H3 resolution 7 cell index of the plant centroid",
        ),
    )
    op.add_column(
        "pv_plants",
        sa.Column(
            "h3_centroid",
            Geometry(geometry_type="POINT", srid=4326, spatial_index=False),
            sa.Computed(_H3_CENTROID_EXPR, persisted=True),
            nullable=True,
            comment="Centroid of the H3 resolution 7 cell (WGS84)",
        ),
    )
    op.create_index("ix_pv_plants_h3_res7", "pv_plants", ["h3_res7"], unique=False)
    op.create_index(
        "idx_pv_plants_h3_centroid",
        "pv_plants",
        ["h3_centroid"],
        unique=False,
        postgresql_using="gist",
    )


def downgrade() -> None:
    """Drop H3 generated columns and indexes from pv_plants."""
    op.drop_index("idx_pv_plants_h3_centroid", table_name="pv_plants", postgresql_using="gist")
    op.drop_index("ix_pv_plants_h3_res7", table_name="pv_plants")
    op.drop_column("pv_plants", "h3_centroid")
    op.drop_column("pv_plants", "h3_res7")
    # The h3 and h3_postgis extensions are intentionally left installed.
