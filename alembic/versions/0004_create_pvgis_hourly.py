"""create pvgis_cells and pvgis_hourly weak-entity tables

Revision ID: 0004_create_pvgis_hourly
Revises: 0003_enable_timescaledb
Create Date: 2026-11-22 20:18:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from GreekRESData.models import H3Index


# revision identifiers, used by Alembic.
revision: str = "0004_create_pvgis_hourly"
down_revision: Union[str, Sequence[str], None] = "0003_enable_timescaledb"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Create pvgis_cells and pvgis_hourly hypertable as weak entities of pv_plants."""
    op.create_table(
        "pvgis_cells",
        sa.Column("plant_id", sa.Integer(), nullable=False, comment="Identifying FK to pv_plants.id"),
        sa.Column("h3_res7", H3Index(), nullable=False, comment="H3 resolution 7 cell index"),
        sa.Column("latitude", sa.Float(), nullable=False, comment="Cell centroid latitude (WGS84)"),
        sa.Column("longitude", sa.Float(), nullable=False, comment="Cell centroid longitude (WGS84)"),
        sa.Column("elevation_m", sa.Float(), nullable=True, comment="Ground elevation reported by PVGIS in meters"),
        sa.Column("radiation_db", sa.String(), nullable=True, comment="Solar radiation database (e.g. PVGIS-SARAH2)"),
        sa.Column("meteo_db", sa.String(), nullable=True, comment="Meteorological database (e.g. ERA5)"),
        sa.Column("slope_deg", sa.Float(), nullable=True, comment="PV module inclination/tilt angle in degrees"),
        sa.Column("azimuth_deg", sa.Float(), nullable=True, comment="PV module azimuth angle in degrees (0=S, -90=E, 90=W)"),
        sa.Column("pv_tech", sa.String(), nullable=True, comment="PV module technology (e.g. c-Si)"),
        sa.Column("peak_power_kw", sa.Float(), nullable=True, comment="Nominal peak power in kW used in calculation"),
        sa.Column("system_loss_pct", sa.Float(), nullable=True, comment="PV system loss percentage used in calculation"),
        sa.Column("year_min", sa.Integer(), nullable=True, comment="Earliest year available in pvgis_hourly for this plant"),
        sa.Column("year_max", sa.Integer(), nullable=True, comment="Latest year available in pvgis_hourly for this plant"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["plant_id"], ["pv_plants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("plant_id"),
    )
    op.create_index("ix_pvgis_cells_h3_res7", "pvgis_cells", ["h3_res7"], unique=False)

    op.create_table(
        "pvgis_hourly",
        sa.Column("plant_id", sa.Integer(), nullable=False, comment="Identifying FK to pv_plants.id"),
        sa.Column("ts", sa.DateTime(timezone=True), nullable=False, comment="UTC observation timestamp"),
        sa.Column("h3_res7", H3Index(), nullable=False, comment="H3 resolution 7 cell index"),
        sa.Column("power_w", postgresql.REAL(), nullable=True, comment="PV system output power in W (P)"),
        sa.Column("irradiance_wm2", postgresql.REAL(), nullable=True, comment="Global irradiance on inclined plane in W/m2 (G(i))"),
        sa.Column("sun_height_deg", postgresql.REAL(), nullable=True, comment="Sun elevation angle in degrees (H_sun)"),
        sa.Column("temp_2m_c", postgresql.REAL(), nullable=True, comment="2-m air temperature in degrees Celsius (T2m)"),
        sa.Column("wind_speed_10m_ms", postgresql.REAL(), nullable=True, comment="10-m wind speed in m/s (WS10m)"),
        sa.Column("is_reconstructed", sa.Boolean(), nullable=True, comment="True when radiation values were reconstructed (Int=1)"),
        sa.ForeignKeyConstraint(["plant_id"], ["pv_plants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("plant_id", "ts"),
    )
    op.create_index("ix_pvgis_hourly_ts", "pvgis_hourly", ["ts"], unique=False)

    # Convert pvgis_hourly into a TimescaleDB hypertable partitioned by ts.
    # create_default_indexes => FALSE keeps indexes strictly in sync with SQLAlchemy metadata.
    op.execute(
        """
        SELECT create_hypertable(
            'pvgis_hourly',
            by_range('ts', INTERVAL '3 months'),
            create_default_indexes => FALSE
        )
        """
    )


def downgrade() -> None:
    """Drop pvgis_hourly hypertable and pvgis_cells table."""
    op.drop_index("ix_pvgis_hourly_ts", table_name="pvgis_hourly")
    op.drop_table("pvgis_hourly")
    op.drop_index("ix_pvgis_cells_h3_res7", table_name="pvgis_cells")
    op.drop_table("pvgis_cells")
