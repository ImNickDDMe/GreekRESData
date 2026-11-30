"""create pv_plants table

Revision ID: 0001_create_pv_plants
Revises:
Create Date: 2026-11-21 23:15:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from geoalchemy2 import Geometry


# revision identifiers, used by Alembic.
revision: str = "0001_create_pv_plants"
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.execute("CREATE EXTENSION IF NOT EXISTS postgis")

    op.create_table(
        "pv_plants",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("rae_id", sa.Integer(), nullable=False, comment="RAE feature id (id1)"),
        sa.Column("application_no", sa.String(), nullable=False, comment="RAE application/file number (aa), e.g. Γ-05252"),
        sa.Column("company", sa.String(), nullable=True, comment="Company behind the plant (company)"),
        sa.Column("status_code", sa.String(), nullable=True, comment="Licensing status code (katastash_code), e.g. 1.3"),
        sa.Column("status_description", sa.String(), nullable=True, comment="Licensing status description (katastash_descr)"),
        sa.Column("license_reference", sa.String(), nullable=True, comment="License number / RAE decision reference (a_m)"),
        sa.Column("power_mw", sa.Float(), nullable=True, comment="Installed/licensed capacity in MW (power_mw)"),
        sa.Column("region", sa.String(), nullable=True, comment="Region (kal_perifereia)"),
        sa.Column("regional_unit", sa.String(), nullable=True, comment="Regional unit (kal_perif_enothta)"),
        sa.Column("municipality", sa.String(), nullable=True, comment="Municipality (kal_dhmos)"),
        sa.Column("municipal_unit", sa.String(), nullable=True, comment="Municipal unit (kal_dhm_enothta)"),
        sa.Column("locality", sa.String(), nullable=True, comment="Site/locality name (thesh)"),
        sa.Column(
            "geom",
            Geometry(geometry_type="MULTIPOLYGON", srid=4326, spatial_index=False),
            nullable=True,
            comment="Plant footprint",
        ),
        sa.Column(
            "location",
            Geometry(geometry_type="POINT", srid=4326, spatial_index=False),
            sa.Computed("ST_PointOnSurface(ST_MakeValid(geom))", persisted=True),
            nullable=True,
            comment="Representative point guaranteed to lie within the footprint",
        ),
        sa.Column("application_date", sa.Date(), nullable=True, comment="Application date (imerominia)"),
        sa.Column("license_issue_date", sa.Date(), nullable=True, comment="License issue date (imerominia_ekdosis_adeias)"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("rae_id"),
        sa.UniqueConstraint("application_no"),
    )
    # Spatial (GiST) indexes, named as geoalchemy2 names them so autogenerate sees no diff.
    op.create_index("idx_pv_plants_geom", "pv_plants", ["geom"], unique=False, postgresql_using="gist")
    op.create_index("idx_pv_plants_location", "pv_plants", ["location"], unique=False, postgresql_using="gist")
    op.create_index("ix_pv_plants_status_code", "pv_plants", ["status_code"], unique=False)
    op.create_index("ix_pv_plants_region", "pv_plants", ["region"], unique=False)


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("ix_pv_plants_region", table_name="pv_plants")
    op.drop_index("ix_pv_plants_status_code", table_name="pv_plants")
    op.drop_index("idx_pv_plants_location", table_name="pv_plants", postgresql_using="gist")
    op.drop_index("idx_pv_plants_geom", table_name="pv_plants", postgresql_using="gist")
    op.drop_table("pv_plants")
    # The postgis extension is intentionally left installed.
