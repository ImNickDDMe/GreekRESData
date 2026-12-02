"""create substations and substation_transformers tables

Revision ID: 0006_create_substations
Revises: 0005_add_pv_plants_substation
Create Date: 2026-12-02 22:22:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from geoalchemy2 import Geometry
from sqlalchemy.dialects import postgresql


# revision identifiers, used by Alembic.
revision: str = "0006_create_substations"
down_revision: Union[str, Sequence[str], None] = "0005_add_pv_plants_substation"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Create substations and substation_transformers tables."""
    op.create_table(
        "substations",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("name", sa.String(), nullable=False, comment="Official name (case sensitive)"),
        sa.Column(
            "geom",
            Geometry(geometry_type="POINT", srid=4326, spatial_index=False),
            nullable=True,
        ),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("name"),
    )
    # Spatial (GiST) index named as geoalchemy2 names it so autogenerate sees no diff.
    op.create_index("idx_substations_geom", "substations", ["geom"], unique=False, postgresql_using="gist")

    op.create_table(
        "substation_transformers",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("substation_id", sa.Integer(), nullable=False, comment="FK to substations.id"),
        sa.Column("name", sa.String(), nullable=False, comment="Official name (case sensitive)"),
        sa.Column("nominal_power", postgresql.REAL(), nullable=True, comment="Nominal power in MVA"),
        sa.Column("thermal_margin", postgresql.REAL(), nullable=True, comment="Thermal margin in MVA"),
        sa.Column("short_circuit_margin", postgresql.REAL(), nullable=True, comment="Short-circuit level margin in MVA"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["substation_id"], ["substations.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "substation_id",
            "name",
            name="uq_substation_transformers_substation_id_name",
        ),
    )
    op.create_index(
        "ix_substation_transformers_substation_id",
        "substation_transformers",
        ["substation_id"],
        unique=False,
    )


def downgrade() -> None:
    """Drop substation_transformers and substations tables."""
    op.drop_index("ix_substation_transformers_substation_id", table_name="substation_transformers")
    op.drop_table("substation_transformers")
    op.drop_index("idx_substations_geom", table_name="substations", postgresql_using="gist")
    op.drop_table("substations")
