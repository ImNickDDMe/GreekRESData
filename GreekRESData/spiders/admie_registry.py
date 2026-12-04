import io
import re

import pandas as pd
import scrapy
from sqlalchemy import create_engine, select

from GreekRESData.items import RESPlantTransformerLoader
from GreekRESData.models import PlantType, RESPlant
from GreekRESData.utils import clean_text

LICENSE_CODE_RE = re.compile(r"ΑΔ-\d+")
XLSX_MAGIC = b"PK\x03\x04"


def _clean_cell(value):
    """Normalize a spreadsheet cell to cleaned text or None (handling NaN/NA)."""
    if value is None or pd.isna(value):
        return None
    return clean_text(value)


class ADMIERegistrySpider(scrapy.Spider):
    """
    Scrapes ADMIE's RES/CHP registry page
    (``https://www.admie.gr/systima/syndesi-hriston/paragogoi-ape``), follows
    the latest ``.xls``/``.xlsx`` link, matches ``RESPlant.license_reference``
    against ``ΡΑΑΕΥ Αρ. Μητρώου``, and yields ``RESPlantTransformerItem``
    records containing the connected substation (``Υ/Σ Σύνδεσης``) to update
    ``res_plants.substation_id``.

    Spider arguments (``-a key=value``):
        plant_type      Optional PlantType filter (e.g. PHOTOVOLTAIC, WIND, HYDRO, BIOMASS)
        status_code     Optional RESPlant.status_code filter (e.g. 1.3)
        limit           Optional cap on number of RESPlant rows loaded from DB
    """

    name = "admie_registry"
    allowed_domains = ["admie.gr"]
    start_urls = ["https://www.admie.gr/systima/syndesi-hriston/paragogoi-ape"]

    LATEST_EXCEL_XPATH = (
        '((//div[contains(@class, "tex2jax_process")]'
        '[.//a[contains(@href, "me_pr_synd_kai_se_leit") and not(contains(@href, "SAHE"))]])[1]'
        '//a[contains(@href, "me_pr_synd_kai_se_leit") and not(contains(@href, "SAHE"))])[last()]/@href'
    )

    LICENSE_COLUMN = "ΡΑΑΕΥ Αρ. Μητρώου"
    SUBSTATION_COLUMN = "Υ/Σ Σύνδεσης"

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

        return [
            (int(plant_id), clean_text(license_ref))
            for plant_id, license_ref in rows
            if clean_text(license_ref)
        ]

    @classmethod
    def _load_spreadsheet(cls, content: bytes) -> pd.DataFrame:
        """
        Open the ADMIE Excel file (``.xls`` via ``xlrd`` or ``.xlsx`` via
        ``openpyxl``) directly using the first row as column headers.
        """
        engine = "openpyxl" if content.startswith(XLSX_MAGIC) else "xlrd"
        df = pd.read_excel(io.BytesIO(content), header=0, engine=engine, dtype=str)
        df.columns = [
            re.sub(r"\s+", " ", str(col)).strip() if pd.notna(col) else ""
            for col in df.columns
        ]
        return df

    @classmethod
    def _build_substation_lookup(cls, df: pd.DataFrame) -> dict[str, str | None]:
        """
        Filter the DataFrame to the relevant columns and map each production
        license reference to its connected substation.

        When multiple rows share the same license reference, prefers rows that:
          1. have a non-empty substation, and
          2. are operational (``+`` in the last column).
        """
        missing_cols = [
            col for col in (cls.LICENSE_COLUMN, cls.SUBSTATION_COLUMN) if col not in df.columns
        ]
        if missing_cols:
            raise KeyError(
                f"Expected column(s) {missing_cols} not found in ADMIE spreadsheet "
                f"(available: {list(df.columns)})"
            )

        last_col = df.columns[-1]
        keep_cols = [cls.LICENSE_COLUMN, cls.SUBSTATION_COLUMN]
        use_last_col = last_col not in keep_cols
        if use_last_col:
            keep_cols.append(last_col)

        filtered = df.loc[:, keep_cols].copy()
        filtered["_license"] = filtered[cls.LICENSE_COLUMN].map(_clean_cell)
        filtered = filtered[filtered["_license"].notna()]
        if filtered.empty:
            return {}

        filtered["_substation"] = filtered[cls.SUBSTATION_COLUMN].map(_clean_cell)
        filtered["_has_substation"] = filtered["_substation"].notna()

        if use_last_col:
            filtered["_is_operational"] = filtered[last_col].map(
                lambda v: _clean_cell(v) == "+"
            )
        else:
            filtered["_is_operational"] = False

        # Sort so the best record per license appears last, then keep last.
        filtered = filtered.sort_values(
            by=["_has_substation", "_is_operational"],
            ascending=[True, True],
            kind="mergesort",
        )
        deduped = filtered.drop_duplicates(subset=["_license"], keep="last")
        return {
            lic: (None if pd.isna(sub) else str(sub))
            for lic, sub in zip(deduped["_license"], deduped["_substation"])
        }

    @staticmethod
    def _match_license(license_ref: str, lookup: dict[str, str | None]):
        """Match exact license_reference first, falling back to an embedded ΑΔ-<digits> code."""
        if license_ref in lookup:
            return license_ref, lookup[license_ref]
        match = LICENSE_CODE_RE.search(license_ref)
        if match:
            code = match.group(0)
            if code in lookup:
                return code, lookup[code]
        return None, None

    def parse(self, response):
        latest_href = response.xpath(self.LATEST_EXCEL_XPATH).get()
        if not latest_href:
            self.logger.error("No Excel file link found on %s", response.url)
            return

        self.logger.info("Following latest ADMIE registry file: %s", response.urljoin(latest_href))
        yield response.follow(latest_href, callback=self.parse_excel)

    def parse_excel(self, response):
        plants = self._fetch_target_plants()
        self.logger.info(
            "Loaded %d RESPlant records with license_reference; parsing ADMIE spreadsheet (%d bytes) from %s",
            len(plants),
            len(response.body),
            response.url,
        )
        if not plants:
            return

        df = self._load_spreadsheet(response.body)
        lookup = self._build_substation_lookup(df)
        self.logger.info(
            "Parsed %d rows (%d distinct licenses) from ADMIE spreadsheet",
            len(df),
            len(lookup),
        )

        matched_count = 0
        with_substation_count = 0

        for plant_id, license_ref in plants:
            matched_license, substation_name = self._match_license(license_ref, lookup)
            if matched_license is None:
                continue

            matched_count += 1
            if substation_name is None:
                continue
            with_substation_count += 1

            loader = RESPlantTransformerLoader()
            loader.add_value("plant_id", plant_id)
            loader.add_value("license_reference", matched_license)
            loader.add_value("substation_name", substation_name)
            yield loader.load_item()

        self.logger.info(
            "Matched %d of %d RES plants in ADMIE registry (%d with substation)",
            matched_count,
            len(plants),
            with_substation_count,
        )
