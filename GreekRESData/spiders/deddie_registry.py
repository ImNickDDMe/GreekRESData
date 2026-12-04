import io
import re

import pandas as pd
import scrapy
from sqlalchemy import create_engine, select

from GreekRESData.items import RESPlantTransformerLoader
from GreekRESData.models import PlantType, RESPlant
from GreekRESData.utils import clean_text

LICENSE_CODE_RE = re.compile(r"ΑΔ-\d+")


def _clean_cell(value):
    """Normalize a spreadsheet cell to cleaned text or None (handling NaN/NA)."""
    if value is None or pd.isna(value):
        return None
    return clean_text(value)


class DEDDIERegistrySpider(scrapy.Spider):
    """
    Downloads DEDDIE's RES/CHP connection registry spreadsheet from
    ``https://deddie.gr/el/ypiresies/ape-sithya/``, opens it with pandas
    (dropping the title banner row so the column headers shift into place),
    matches ``RESPlant.license_reference`` values against the
    ``Άδεια Παραγωγής (ΑΔ ΡΑΕ)`` column, and yields ``RESPlantTransformerItem``
    records containing the connected HV/MV transformer
    (``Μετασχηματιστής ΥΤ / ΜΤ``) and substation (``Υποσταθμός ΥΤ / ΜΤ``)
    to update ``res_plants.(substation_id, transformer_id)``.

    Spider arguments (``-a key=value``):
        plant_type      Optional PlantType filter (e.g. PHOTOVOLTAIC, WIND, HYDRO, BIOMASS)
        status_code     Optional RESPlant.status_code filter (e.g. 1.3)
        limit           Optional cap on number of RESPlant rows loaded from DB
    """

    name = "deddie_registry"
    allowed_domains = ["deddie.gr"]

    SOURCE_URL = "https://deddie.gr/el/ypiresies/ape-sithya/"

    LICENSE_COLUMN = "Άδεια Παραγωγής (ΑΔ ΡΑΕ)"
    SUBSTATION_COLUMN = "Υποσταθμός ΥΤ / ΜΤ"
    TRANSFORMER_COLUMN = "Μετασχηματιστής ΥΤ / ΜΤ"
    ACTIVATION_DATE_COLUMN = "Ημ/νία Ενεργοποίησης"
    CANCELLATION_DATE_COLUMN = "Ημ/νία Ακύρωσης Αίτησης"

    custom_settings = {
        "ITEM_PIPELINES": {
            "GreekRESData.pipelines.RESPlantTransformerPostgresPipeline": 320,
        },
        "USER_AGENT": "GreekRESData/1.0",
        "DOWNLOAD_TIMEOUT": 120,
        "DOWNLOAD_WARNSIZE": 64 * 1024 * 1024,
    }

    def __init__(self, plant_type=None, status_code=None, limit=None, *args, **kwargs):
        super().__init__(*args, **kwargs)
        if plant_type is not None:
            try:
                self.plant_type = PlantType[str(plant_type).strip().upper()]
            except KeyError as exc:
                valid = ", ".join(t.value for t in PlantType)
                raise ValueError(f"Unknown plant_type {plant_type!r}; expected one of: {valid}") from exc
        else:
            self.plant_type = None
        self.status_code = status_code
        self.limit = int(limit) if limit is not None else None

    def _fetch_target_plants(self):
        """Load (plant_id, license_reference) pairs from res_plants."""
        database_url = self.settings.get("DATABASE_URL")
        if not database_url:
            raise ValueError("DATABASE_URL setting is required to load license references from res_plants")

        stmt = (
            select(RESPlant.id, RESPlant.license_reference)
            .where(RESPlant.license_reference.is_not(None))
            .order_by(RESPlant.id)
        )
        if self.plant_type is not None:
            stmt = stmt.where(RESPlant.plant_type == self.plant_type)
        if self.status_code is not None:
            stmt = stmt.where(RESPlant.status_code == str(self.status_code))
        if self.limit is not None:
            stmt = stmt.limit(self.limit)

        engine = create_engine(database_url, pool_pre_ping=True)
        try:
            with engine.connect() as conn:
                rows = conn.execute(stmt).all()
        finally:
            engine.dispose()

        return [(int(plant_id), clean_text(license_ref)) for plant_id, license_ref in rows if clean_text(license_ref)]

    @classmethod
    def _load_spreadsheet(cls, content: bytes) -> pd.DataFrame:
        """
        Open the Excel file with pandas, remove the first banner row, and shift
        all remaining rows up so row 2 becomes the column header row.
        """
        raw_df = pd.read_excel(io.BytesIO(content), header=None, engine="openpyxl", dtype=str)
        if raw_df.shape[0] < 2:
            return pd.DataFrame()

        # Drop the first row (title banner) and shift all cells up.
        df = raw_df.iloc[1:].reset_index(drop=True)
        df.columns = [str(col).strip() if pd.notna(col) else "" for col in df.iloc[0]]
        df = df.iloc[1:].reset_index(drop=True)
        return df

    @classmethod
    def _build_transformer_lookup(cls, df: pd.DataFrame) -> dict[str, tuple[str | None, str | None]]:
        """
        Filter the DataFrame to the relevant columns and map each production
        license reference to its connected ``(substation_name, transformer_name)``.

        When multiple rows share the same license reference, prefers rows that:
          1. have a non-empty transformer,
          2. have a non-empty substation,
          3. are not cancelled, and
          4. have an activation date.
        """
        missing_cols = [col for col in (cls.LICENSE_COLUMN, cls.TRANSFORMER_COLUMN) if col not in df.columns]
        if missing_cols:
            raise KeyError(f"Expected column(s) {missing_cols} not found in DEDDIE spreadsheet")

        keep_cols = [cls.LICENSE_COLUMN, cls.TRANSFORMER_COLUMN]
        for optional_col in (cls.SUBSTATION_COLUMN, cls.CANCELLATION_DATE_COLUMN, cls.ACTIVATION_DATE_COLUMN):
            if optional_col in df.columns:
                keep_cols.append(optional_col)

        filtered = df.loc[:, keep_cols].copy()
        filtered["_license"] = filtered[cls.LICENSE_COLUMN].map(_clean_cell)
        filtered = filtered[filtered["_license"].notna()]
        if filtered.empty:
            return {}

        filtered["_transformer"] = filtered[cls.TRANSFORMER_COLUMN].map(_clean_cell)
        filtered["_has_transformer"] = filtered["_transformer"].notna()

        if cls.SUBSTATION_COLUMN in filtered.columns:
            filtered["_substation"] = filtered[cls.SUBSTATION_COLUMN].map(_clean_cell)
            filtered["_has_substation"] = filtered["_substation"].notna()
        else:
            filtered["_substation"] = None
            filtered["_has_substation"] = False

        if cls.CANCELLATION_DATE_COLUMN in filtered.columns:
            filtered["_not_cancelled"] = filtered[cls.CANCELLATION_DATE_COLUMN].map(
                lambda v: _clean_cell(v) is None
            )
        else:
            filtered["_not_cancelled"] = True

        if cls.ACTIVATION_DATE_COLUMN in filtered.columns:
            filtered["_is_activated"] = filtered[cls.ACTIVATION_DATE_COLUMN].map(
                lambda v: _clean_cell(v) is not None
            )
        else:
            filtered["_is_activated"] = False

        # Sort so the best record per license appears last, then keep last.
        filtered = filtered.sort_values(
            by=["_has_transformer", "_has_substation", "_not_cancelled", "_is_activated"],
            ascending=[True, True, True, True],
            kind="mergesort",
        )
        deduped = filtered.drop_duplicates(subset=["_license"], keep="last")
        return {
            lic: (
                None if pd.isna(sub) else str(sub),
                None if pd.isna(tf) else str(tf),
            )
            for lic, sub, tf in zip(deduped["_license"], deduped["_substation"], deduped["_transformer"])
        }

    @staticmethod
    def _match_license(license_ref: str, lookup: dict[str, tuple[str | None, str | None]]):
        """Match exact license_reference first, falling back to an embedded ΑΔ-<digits> code."""
        if license_ref in lookup:
            return license_ref, lookup[license_ref]
        match = LICENSE_CODE_RE.search(license_ref)
        if match:
            code = match.group(0)
            if code in lookup:
                return code, lookup[code]
        return None, (None, None)

    async def start(self):
        yield scrapy.Request(url=self.SOURCE_URL, callback=self.parse)

    def parse(self, response):
        plants = self._fetch_target_plants()
        self.logger.info(
            "Loaded %d RESPlant records with license_reference; parsing DEDDIE spreadsheet (%d bytes) from %s",
            len(plants),
            len(response.body),
            response.url,
        )
        if not plants:
            return

        df = self._load_spreadsheet(response.body)
        lookup = self._build_transformer_lookup(df)
        self.logger.info(
            "Parsed %d rows (%d distinct licenses) from DEDDIE spreadsheet",
            len(df),
            len(lookup),
        )

        matched_count = 0
        with_transformer_count = 0

        for plant_id, license_ref in plants:
            matched_license, (substation_name, transformer_name) = self._match_license(license_ref, lookup)
            if matched_license is None:
                continue

            matched_count += 1
            if transformer_name is not None:
                with_transformer_count += 1

            loader = RESPlantTransformerLoader()
            loader.add_value("plant_id", plant_id)
            loader.add_value("license_reference", matched_license)
            loader.add_value("substation_name", substation_name)
            loader.add_value("transformer_name", transformer_name)
            yield loader.load_item()

        self.logger.info(
            "Matched %d of %d RES plants in DEDDIE registry (%d with transformer)",
            matched_count,
            len(plants),
            with_transformer_count,
        )
