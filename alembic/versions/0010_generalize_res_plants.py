"""generalize pv_plants into res_plants for all renewable energy types

Revision ID: 0010_generalize_res_plants
Revises: 0009
Create Date: 2026-12-04 17:58:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from geoalchemy2 import Geometry

from GreekRESData.models import H3Index


# revision identifiers, used by Alembic.
revision: str = "0010_generalize_res_plants"
down_revision: Union[str, Sequence[str], None] = "0009"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

plant_type_enum = sa.Enum(
    "PHOTOVOLTAIC",
    "WIND",
    "HYDRO",
    "BIOMASS",
    name="plant_type",
)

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
    """Rename pv_plants -> res_plants, add plant_type enum, scope rae_id uniqueness per type, and generalize geom."""
    plant_type_enum.create(op.get_bind(), checkfirst=True)

    # Rename table in-place so existing rows, pvgis_cells/pvgis_hourly FKs, and TimescaleDB chunks remain intact.
    op.rename_table("pv_plants", "res_plants")
    op.execute("ALTER SEQUENCE pv_plants_id_seq RENAME TO res_plants_id_seq")

    # Rename constraints and non-generated indexes to match res_plants naming.
    op.execute("ALTER TABLE res_plants RENAME CONSTRAINT pv_plants_pkey TO res_plants_pkey")
    op.execute("ALTER TABLE res_plants RENAME CONSTRAINT pv_plants_application_no_key TO res_plants_application_no_key")
    op.execute("ALTER TABLE res_plants RENAME CONSTRAINT pv_plants_substation_id_fkey TO res_plants_substation_id_fkey")
    op.execute("ALTER TABLE res_plants RENAME CONSTRAINT pv_plants_transformer_id_fkey TO res_plants_transformer_id_fkey")

    op.execute("ALTER INDEX idx_pv_plants_geom RENAME TO idx_res_plants_geom")
    op.execute("ALTER INDEX ix_pv_plants_status_code RENAME TO ix_res_plants_status_code")
    op.execute("ALTER INDEX ix_pv_plants_region RENAME TO ix_res_plants_region")
    op.execute("ALTER INDEX ix_pv_plants_substation_id RENAME TO ix_res_plants_substation_id")
    op.execute("ALTER INDEX ix_pv_plants_transformer_id RENAME TO ix_res_plants_transformer_id")

    # Add plant_type column, backfilling all existing PV rows as PHOTOVOLTAIC.
    op.add_column(
        "res_plants",
        sa.Column(
            "plant_type",
            plant_type_enum,
            nullable=False,
            server_default="PHOTOVOLTAIC",
            comment="Renewable energy technology (PHOTOVOLTAIC, WIND, HYDRO, BIOMASS)",
        ),
    )
    op.alter_column("res_plants", "plant_type", server_default=None)

    # Replace global UNIQUE(rae_id) with per-technology UNIQUE(plant_type, rae_id).
    op.drop_constraint("pv_plants_rae_id_key", "res_plants", type_="unique")
    op.create_unique_constraint("uq_res_plants_plant_type_rae_id", "res_plants", ["plant_type", "rae_id"])
    op.create_index("ix_res_plants_plant_type", "res_plants", ["plant_type"], unique=False)

    # Generalize geom from MULTIPOLYGON to GEOMETRY (e.g. MultiPolygon for PV/wind/biomass, MultiPoint for hydro).
    # PostgreSQL requires dropping generated columns that depend on geom before altering its type.
    op.drop_index("idx_pv_plants_h3_centroid", table_name="res_plants", postgresql_using="gist")
    op.drop_index("ix_pv_plants_h3_res7", table_name="res_plants")
    op.drop_index("idx_pv_plants_location", table_name="res_plants", postgresql_using="gist")
    op.drop_column("res_plants", "h3_centroid")
    op.drop_column("res_plants", "h3_res7")
    op.drop_column("res_plants", "location")

    op.execute(
        "ALTER TABLE res_plants "
        "ALTER COLUMN geom TYPE geometry(Geometry, 4326) "
        "USING geom::geometry(Geometry, 4326)"
    )

    # Recreate generated spatial and H3 columns and their indexes.
    op.add_column(
        "res_plants",
        sa.Column(
            "location",
            Geometry(geometry_type="POINT", srid=4326, spatial_index=False),
            sa.Computed("ST_PointOnSurface(ST_MakeValid(geom))", persisted=True),
            nullable=True,
            comment="Representative point guaranteed to lie within the footprint",
        ),
    )
    op.add_column(
        "res_plants",
        sa.Column(
            "h3_res7",
            H3Index(),
            sa.Computed(_H3_RES7_EXPR, persisted=True),
            nullable=True,
            comment="H3 resolution 7 cell index of the plant centroid",
        ),
    )
    op.add_column(
        "res_plants",
        sa.Column(
            "h3_centroid",
            Geometry(geometry_type="POINT", srid=4326, spatial_index=False),
            sa.Computed(_H3_CENTROID_EXPR, persisted=True),
            nullable=True,
            comment="Centroid of the H3 resolution 7 cell (WGS84)",
        ),
    )
    op.create_index("idx_res_plants_location", "res_plants", ["location"], unique=False, postgresql_using="gist")
    op.create_index("ix_res_plants_h3_res7", "res_plants", ["h3_res7"], unique=False)
    op.create_index("idx_res_plants_h3_centroid", "res_plants", ["h3_centroid"], unique=False, postgresql_using="gist")

    # Update column comments to reflect the generalized schema.
    op.execute("COMMENT ON COLUMN res_plants.rae_id IS 'RAE feature id (id1); unique per plant_type'")
    op.execute("COMMENT ON COLUMN res_plants.geom IS 'Plant footprint (MultiPolygon) or location (MultiPoint)'")
    op.execute("COMMENT ON COLUMN pvgis_cells.plant_id IS 'Identifying FK to res_plants.id'")
    op.execute("COMMENT ON COLUMN pvgis_hourly.plant_id IS 'Identifying FK to res_plants.id'")


def downgrade() -> None:
    """Revert res_plants back to pv_plants (requires only MultiPolygon PHOTOVOLTAIC rows)."""
    op.drop_index("idx_res_plants_h3_centroid", table_name="res_plants", postgresql_using="gist")
    op.drop_index("ix_res_plants_h3_res7", table_name="res_plants")
    op.drop_index("idx_res_plants_location", table_name="res_plants", postgresql_using="gist")
    op.drop_column("res_plants", "h3_centroid")
    op.drop_column("res_plants", "h3_res7")
    op.drop_column("res_plants", "location")

    op.execute(
        "ALTER TABLE res_plants "
        "ALTER COLUMN geom TYPE geometry(MultiPolygon, 4326) "
        "USING geom::geometry(MultiPolygon, 4326)"
    )

    op.add_column(
        "res_plants",
        sa.Column(
            "location",
            Geometry(geometry_type="POINT", srid=4326, spatial_index=False),
            sa.Computed("ST_PointOnSurface(ST_MakeValid(geom))", persisted=True),
            nullable=True,
            comment="Representative point guaranteed to lie within the footprint",
        ),
    )
    op.add_column(
        "res_plants",
        sa.Column(
            "h3_res7",
            H3Index(),
            sa.Computed(_H3_RES7_EXPR, persisted=True),
            nullable=True,
            comment="H3 resolution 7 cell index of the plant centroid",
        ),
    )
    op.add_column(
        "res_plants",
        sa.Column(
            "h3_centroid",
            Geometry(geometry_type="POINT", srid=4326, spatial_index=False),
            sa.Computed(_H3_CENTROID_EXPR, persisted=True),
            nullable=True,
            comment="Centroid of the H3 resolution 7 cell (WGS84)",
        ),
    )
    op.create_index("idx_pv_plants_location", "res_plants", ["location"], unique=False, postgresql_using="gist")
    op.create_index("ix_pv_plants_h3_res7", "res_plants", ["h3_res7"], unique=False)
    op.create_index("idx_pv_plants_h3_centroid", "res_plants", ["h3_centroid"], unique=False, postgresql_using="gist")

    op.drop_index("ix_res_plants_plant_type", table_name="res_plants")
    op.drop_constraint("uq_res_plants_plant_type_rae_id", "res_plants", type_="unique")
    op.drop_column("res_plants", "plant_type")
    op.create_unique_constraint("pv_plants_rae_id_key", "res_plants", ["rae_id"])

    op.execute("ALTER INDEX idx_res_plants_geom RENAME TO idx_pv_plants_geom")
    op.execute("ALTER INDEX ix_res_plants_status_code RENAME TO ix_pv_plants_status_code")
    op.execute("ALTER INDEX ix_res_plants_region RENAME TO ix_pv_plants_region")
    op.execute("ALTER INDEX ix_res_plants_substation_id RENAME TO ix_pv_plants_substation_id")
    op.execute("ALTER INDEX ix_res_plants_transformer_id RENAME TO ix_pv_plants_transformer_id")

    op.execute("ALTER TABLE res_plants RENAME CONSTRAINT res_plants_pkey TO pv_plants_pkey")
    op.execute("ALTER TABLE res_plants RENAME CONSTRAINT res_plants_application_no_key TO pv_plants_application_no_key")
    op.execute("ALTER TABLE res_plants RENAME CONSTRAINT res_plants_substation_id_fkey TO pv_plants_substation_id_fkey")
    op.execute("ALTER TABLE res_plants RENAME CONSTRAINT res_plants_transformer_id_fkey TO pv_plants_transformer_id_fkey")

    op.execute("ALTER SEQUENCE res_plants_id_seq RENAME TO pv_plants_id_seq")
    op.rename_table("res_plants", "pv_plants")

    op.execute("COMMENT ON COLUMN pv_plants.rae_id IS 'RAE feature id (id1)'")
    op.execute("COMMENT ON COLUMN pv_plants.geom IS 'Plant footprint'")
    op.execute("COMMENT ON COLUMN pvgis_cells.plant_id IS 'Identifying FK to pv_plants.id'")
    op.execute("COMMENT ON COLUMN pvgis_hourly.plant_id IS 'Identifying FK to pv_plants.id'")

    plant_type_enum.drop(op.get_bind(), checkfirst=True)
