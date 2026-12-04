import enum

from sqlalchemy.dialects.postgresql import REAL
from sqlalchemy.dialects.postgresql.base import ischema_names
from sqlalchemy.orm import declarative_base, relationship
from sqlalchemy import (
    Boolean,
    Column,
    Computed,
    Enum,
    ForeignKey,
    Integer,
    Float,
    Date,
    DateTime,
    String,
    Index,
    UniqueConstraint,
    func,
)
from sqlalchemy.types import UserDefinedType
from geoalchemy2 import Geometry

Base = declarative_base()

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


class H3Index(UserDefinedType):
    """PostgreSQL ``h3index`` type provided by the ``h3`` extension."""

    cache_ok = True

    def get_col_spec(self, **kw):
        return "h3index"


ischema_names["h3index"] = H3Index

class PlantType(str, enum.Enum):
    """Renewable energy source technology classification."""

    PHOTOVOLTAIC = "PHOTOVOLTAIC"
    WIND = "WIND"
    HYDRO = "HYDRO"
    BIOMASS = "BIOMASS"


class RESPlant(Base):
    """
    The main model representing the res_plants table,
    and its available database operations.

    Source: RAE GeoServer WFS layers (``rae_status:V_SDI_R_PHOTOVOLTAICS13``,
    ``rae_status:V_SDI_R_AIOLIKA13``, ``rae_status:V_SDI_R_HYDRO13``,
    ``rae_status:V_SDI_R_BIOMAZA13``).
    """

    __tablename__ = "res_plants"

    # Identifiers
    id = Column(Integer, primary_key=True, autoincrement=True)
    rae_id = Column(Integer, nullable=False, comment="RAE feature id (id1); unique per plant_type")
    application_no = Column(String, nullable=False, unique=True, comment="RAE application/file number (aa), e.g. Γ-05252")
    plant_type = Column(
        Enum(PlantType, name="plant_type"),
        nullable=False,
        comment="Renewable energy technology (PHOTOVOLTAIC, WIND, HYDRO, BIOMASS)",
    )

    # Operator
    company = Column(String, comment="Company behind the plant (company)")

    # Status
    status_code = Column(String, comment="Licensing status code (katastash_code), e.g. 1.3")
    status_description = Column(String, comment="Licensing status description (katastash_descr)")
    license_reference = Column(String, comment="License number / RAE decision reference (a_m)")
    substation_id = Column(
        Integer,
        ForeignKey("substations.id", ondelete="SET NULL"),
        nullable=True,
        comment="Connected HV/MV substation FK (substations.id)",
    )
    transformer_id = Column(
        Integer,
        ForeignKey("substation_transformers.id", ondelete="SET NULL"),
        nullable=True,
        comment="Connected HV/MV transformer FK (substation_transformers.id)",
    )

    # Power
    power_mw = Column(Float, comment="Installed/licensed capacity in MW (power_mw)")

    # Location (Kallikratis administrative divisions)
    region = Column(String, comment="Region (kal_perifereia)")
    regional_unit = Column(String, comment="Regional unit (kal_perif_enothta)")
    municipality = Column(String, comment="Municipality (kal_dhmos)")
    municipal_unit = Column(String, comment="Municipal unit (kal_dhm_enothta)")
    locality = Column(String, comment="Site/locality name (thesh)")

    # Spatial (WGS84)
    geom = Column(
        Geometry(geometry_type="GEOMETRY", srid=4326, spatial_index=True),
        comment="Plant footprint (MultiPolygon) or location (MultiPoint)"
    )
    location = Column(
        Geometry(geometry_type="POINT", srid=4326, spatial_index=True),
        # ST_MakeValid guards against invalid/collapsed footprints: RAE serves
        # coordinates rounded to 3 decimals (~100 m), which distorts small plants.
        Computed("ST_PointOnSurface(ST_MakeValid(geom))", persisted=True),
        comment="Representative point guaranteed to lie within the footprint"
    )
    h3_res7 = Column(
        H3Index(),
        Computed(_H3_RES7_EXPR, persisted=True),
        comment="H3 resolution 7 cell index of the plant centroid",
    )
    h3_centroid = Column(
        Geometry(geometry_type="POINT", srid=4326, spatial_index=True),
        Computed(_H3_CENTROID_EXPR, persisted=True),
        comment="Centroid of the H3 resolution 7 cell (WGS84)",
    )

    # Key dates
    application_date = Column(Date, comment="Application date (imerominia)")
    license_issue_date = Column(Date, comment="License issue date (imerominia_ekdosis_adeias)")

    # Bookkeeping
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

    __table_args__ = (
        UniqueConstraint("plant_type", "rae_id", name="uq_res_plants_plant_type_rae_id"),
        Index("ix_res_plants_plant_type", "plant_type"),
        Index("ix_res_plants_status_code", "status_code"),
        Index("ix_res_plants_region", "region"),
        Index("ix_res_plants_h3_res7", "h3_res7"),
        Index("ix_res_plants_substation_id", "substation_id"),
        Index("ix_res_plants_transformer_id", "transformer_id"),
    )

    substation = relationship("Substation", back_populates="res_plants")
    transformer = relationship("SubstationTransformer", back_populates="res_plants")
    pvgis_cell = relationship("PVGISCell", back_populates="plant", uselist=False, passive_deletes=True)
    pvgis_hourly = relationship("PVGISHourly", back_populates="plant", passive_deletes=True)


class ProtectedZone(Base):
    __tablename__ = "protected_zones"

    # Identifiers
    id = Column(Integer, primary_key=True, autoincrement=True)
    rae_id = Column(Integer, nullable=False, unique=True, comment="RAE feature id (id1)")
    name = Column(String, nullable=False, comment="Protected zone name")
    type = Column(String, nullable=False)

    # Location
    region = Column(String, comment="Region (kal_perifereia)")
    regional_unit = Column(String, comment="Regional unit (kal_perif_enothta)")
    municipality = Column(String, comment="Municipality (kal_dhmos)")
    municipal_unit = Column(String, comment="Municipal unit (kal_dhm_enothta)")

    # Spatial (WGS84)
    geom = Column(
        Geometry(geometry_type="MULTIPOLYGON", srid=4326, spatial_index=True),
        comment="Plant footprint"
    )

    # Bookkeeping
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

class PVGISCell(Base):
    """
    Weak entity storing PVGIS ``seriescalc`` metadata per PV plant.

    Identified by ``plant_id`` (FK to ``res_plants.id``) and records the H3
    resolution-7 cell, optimal tilt/azimuth, elevation, radiation/meteo
    database, and fetched year coverage so spider runs can resume cleanly.
    """

    __tablename__ = "pvgis_cells"

    plant_id = Column(
        Integer,
        ForeignKey("res_plants.id", ondelete="CASCADE"),
        primary_key=True,
        comment="Identifying FK to res_plants.id",
    )
    h3_res7 = Column(H3Index(), nullable=False, comment="H3 resolution 7 cell index")
    latitude = Column(Float, nullable=False, comment="Cell centroid latitude (WGS84)")
    longitude = Column(Float, nullable=False, comment="Cell centroid longitude (WGS84)")
    elevation_m = Column(Float, comment="Ground elevation reported by PVGIS in meters")
    radiation_db = Column(String, comment="Solar radiation database (e.g. PVGIS-SARAH2)")
    meteo_db = Column(String, comment="Meteorological database (e.g. ERA5)")
    slope_deg = Column(Float, comment="PV module inclination/tilt angle in degrees")
    azimuth_deg = Column(Float, comment="PV module azimuth angle in degrees (0=S, -90=E, 90=W)")
    pv_tech = Column(String, comment="PV module technology (e.g. c-Si)")
    peak_power_kw = Column(Float, comment="Nominal peak power in kW used in calculation")
    system_loss_pct = Column(Float, comment="PV system loss percentage used in calculation")
    year_min = Column(Integer, comment="Earliest year available in pvgis_hourly for this plant")
    year_max = Column(Integer, comment="Latest year available in pvgis_hourly for this plant")

    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

    plant = relationship("RESPlant", back_populates="pvgis_cell")

    __table_args__ = (
        Index("ix_pvgis_cells_h3_res7", "h3_res7"),
    )


class PVGISHourly(Base):
    """
    Weak entity storing hourly PVGIS ``seriescalc`` time-series as a TimescaleDB
    hypertable.

    Keyed by ``(plant_id, ts)`` with ``plant_id`` referencing ``res_plants.id``
    and partitioned on ``ts``. Values correspond to normalized PV power
    (W per ``peak_power_kw``) and plane-of-array irradiance/weather.
    """

    __tablename__ = "pvgis_hourly"

    plant_id = Column(
        Integer,
        ForeignKey("res_plants.id", ondelete="CASCADE"),
        primary_key=True,
        comment="Identifying FK to res_plants.id",
    )
    ts = Column(DateTime(timezone=True), primary_key=True, comment="UTC observation timestamp")
    h3_res7 = Column(H3Index(), nullable=False, comment="H3 resolution 7 cell index")
    power_w = Column(REAL, comment="PV system output power in W (P)")
    irradiance_wm2 = Column(REAL, comment="Global irradiance on inclined plane in W/m2 (G(i))")
    sun_height_deg = Column(REAL, comment="Sun elevation angle in degrees (H_sun)")
    temp_2m_c = Column(REAL, comment="2-m air temperature in degrees Celsius (T2m)")
    wind_speed_10m_ms = Column(REAL, comment="10-m wind speed in m/s (WS10m)")
    is_reconstructed = Column(Boolean, comment="True when radiation values were reconstructed (Int=1)")

    plant = relationship("RESPlant", back_populates="pvgis_hourly")

    __table_args__ = (
        Index("ix_pvgis_hourly_ts", "ts"),
    )

class Substation(Base):
    """
    Strong entity storing information about substations
    from the distribution operator's (DEDDIE) web app.
    """

    __tablename__ = "substations"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String, nullable=False, unique=True, comment="Official name (case sensitive)")
    geom = Column(
        Geometry(geometry_type="POINT", srid=4326, spatial_index=True),
    )

    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

    transformers = relationship(
        "SubstationTransformer",
        back_populates="substation",
        cascade="all, delete-orphan",
    )
    res_plants = relationship("RESPlant", back_populates="substation")
    curtailments = relationship(
        "TransformerCurtailment",
        back_populates="substation",
        passive_deletes=True,
    )


class TransformerStatus(str, enum.Enum):
    """Margin status indicator for a DEDDIE substation transformer."""

    RED = "RED"
    ORANGE = "ORANGE"
    GREEN = "GREEN"


class SubstationTransformer(Base):
    """
    Entity storing each transformer's technical specifications for a specific
    substation.

    Identified by surrogate PK ``id`` with a unique constraint on
    ``(substation_id, name)``.
    """

    __tablename__ = "substation_transformers"

    id = Column(Integer, primary_key=True, autoincrement=True)
    substation_id = Column(
        Integer,
        ForeignKey("substations.id", ondelete="CASCADE"),
        nullable=False,
        comment="FK to substations.id",
    )
    name = Column(String, nullable=False, comment="Official name (case sensitive)")
    nominal_power = Column(REAL, comment="Nominal power in MVA")
    thermal_margin = Column(REAL, comment="Thermal margin in MVA")
    short_circuit_margin = Column(REAL, comment="Short-circuit level margin in MVA")
    status = Column(
        Enum(TransformerStatus, name="transformer_status"),
        nullable=True,
        comment="Margin status indicator from DEDDIE (RED, ORANGE, GREEN)",
    )

    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

    substation = relationship("Substation", back_populates="transformers")
    res_plants = relationship("RESPlant", back_populates="transformer")
    curtailments = relationship(
        "TransformerCurtailment",
        back_populates="transformer",
        passive_deletes=True,
    )

    __table_args__ = (
        UniqueConstraint("substation_id", "name", name="uq_substation_transformers_substation_id_name"),
        Index("ix_substation_transformers_substation_id", "substation_id"),
    )


class TransformerCurtailment(Base):
    """
    Weak entity storing 15-minute RES curtailment time-series per HV/MV
    transformer as a TimescaleDB hypertable.

    Sourced from DEDDIE's curtailment reports issued per ADMIE's orders
    (``apokopes-stathmon-ape-sithya-kat-entoli-admhe``). Keyed by
    ``(transformer_id, ts)`` with ``transformer_id`` referencing
    ``substation_transformers.id`` and partitioned on ``ts``.
    """

    __tablename__ = "transformer_curtailments"

    transformer_id = Column(
        Integer,
        ForeignKey("substation_transformers.id", ondelete="CASCADE"),
        primary_key=True,
        comment="Identifying FK to substation_transformers.id",
    )
    ts = Column(
        DateTime(timezone=True),
        primary_key=True,
        comment="UTC start timestamp of the 15-minute interval",
    )
    substation_id = Column(
        Integer,
        ForeignKey("substations.id", ondelete="CASCADE"),
        nullable=False,
        comment="FK to substations.id",
    )
    curtailed_power_mw = Column(
        REAL,
        nullable=False,
        comment="Total installed RES power curtailed on this transformer during the interval (MW)",
    )
    curtailed_plant_count = Column(
        Integer,
        nullable=False,
        server_default="0",
        comment="Number of RES plants curtailed on this transformer during the interval",
    )

    transformer = relationship("SubstationTransformer", back_populates="curtailments")
    substation = relationship("Substation", back_populates="curtailments")

    __table_args__ = (
        Index("ix_transformer_curtailments_ts", "ts"),
        Index("ix_transformer_curtailments_substation_id", "substation_id"),
    )