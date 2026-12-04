from datetime import date, datetime, time
import io
import re

import openpyxl
import scrapy
from sqlalchemy import create_engine, func, select

from GreekRESData.items import TransformerCurtailmentDayLoader
from GreekRESData.models import TransformerCurtailment
from GreekRESData.utils import athens_local_to_utc, clean_text, normalize_greek_name, to_float, to_int

SHEET_DATE_RE = re.compile(r"(\d{1,2})[./-](\d{1,2})[./-](\d{2,4})")
TIME_STR_RE = re.compile(r"^(\d{1,2}):(\d{2})(?::(\d{2}))?$")
FEEDER_VALUE_RE = re.compile(r".+/\s*\d+")
YEAR_RE = re.compile(r"\b(20\d{2})\b")


def _as_bool(value, default=False):
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "y", "on"}


def _parse_time_header(value) -> time | None:
    if isinstance(value, datetime):
        return value.time().replace(second=0, microsecond=0)
    if isinstance(value, time):
        return value.replace(second=0, microsecond=0)
    if isinstance(value, str):
        match = TIME_STR_RE.match(value.strip())
        if match:
            hour, minute = int(match.group(1)), int(match.group(2))
            if 0 <= hour <= 23 and 0 <= minute <= 59:
                return time(hour, minute)
    return None


def _parse_sheet_date(sheet_name: str) -> date | None:
    match = SHEET_DATE_RE.search(sheet_name.strip())
    if not match:
        return None
    day, month, year = int(match.group(1)), int(match.group(2)), int(match.group(3))
    if year < 100:
        year += 2000
    try:
        return date(year, month, day)
    except ValueError:
        return None


def _parse_injection_fraction(value) -> float | None:
    """
    Parse a quarter-hour cell value representing allowed active-power injection
    fraction (``1`` / ``100%`` = no curtailment, ``0`` / ``0%`` = full curtailment).

    Returns a float in ``[0.0, 1.0]`` or ``None`` for blanks / malformed strings.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        val = float(value)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        is_pct = text.endswith("%")
        if is_pct:
            text = text[:-1].strip()
        parsed = to_float(text)
        if parsed is None:
            return None
        val = parsed / 100.0 if is_pct else parsed
    else:
        return None

    if val > 1.0 and val <= 100.0:
        val /= 100.0
    if 0.0 <= val <= 1.0:
        return val
    return None


class DEDDIECurtailmentsSpider(scrapy.Spider):
    """
    Scrapes DEDDIE's ADMIE-ordered RES/CHP curtailment reports from
    ``https://www.deddie.gr/el/ypiresies/ananeosimes-piges-energeias/apokopes-stathmon-ape-sithya-kat-entoli-admhe/``,
    downloads each Excel workbook (2024–present), aggregates curtailed
    installed capacity (MW) per transformer for every 15-minute interval of
    each curtailment day, and yields one ``TransformerCurtailmentDayItem`` per
    daily sheet to ``TransformerCurtailmentPostgresPipeline``.

    Handles all DEDDIE report layout revisions:
      * **2024 multi-month workbook**: joins daily curtailment sheets via
        ``Α/Α`` against the first master-list sheet (``ΛΙΣΤΑ ΜΝΗΜΟΝΙΟΥ ...``).
      * **2025 monthly workbooks**: self-contained daily sheets with headers on
        row 1, including automatic detection of swapped ``Υ/Σ ΥΤ/ΜΤ`` /
        ``Γραμμή ΜΤ`` columns (e.g. ``13.07.2025``).
      * **2026+ monthly workbooks**: self-contained daily sheets with legend
        banner rows above the header row.

    Spider arguments (``-a key=value``):
        year            Optional year or comma-separated years to ingest (e.g. ``2025`` or ``2025,2026``)
        skip_existing   Skip report dates already present in ``transformer_curtailments`` (default ``false``)
        limit           Optional cap on number of Excel workbooks fetched (useful for smoke tests)
    """

    name = "deddie_curtailments"
    allowed_domains = ["deddie.gr"]
    start_urls = [
        "https://www.deddie.gr/el/ypiresies/ananeosimes-piges-energeias/apokopes-stathmon-ape-sithya-kat-entoli-admhe/"
    ]

    EXCEL_LINK_XPATH = (
        '//section[contains(@class, "dynamic-content-card_links")]'
        '//a[contains(@href, ".xlsx") or contains(@href, ".xls")]'
    )
    FALLBACK_LINK_XPATH = '//main//a[contains(@href, ".xlsx") or contains(@href, ".xls")]'

    custom_settings = {
        "ITEM_PIPELINES": {
            "GreekRESData.pipelines.TransformerCurtailmentPostgresPipeline": 350,
        },
        "USER_AGENT": "GreekRESData/1.0",
        "DOWNLOAD_TIMEOUT": 180,
        "DOWNLOAD_WARNSIZE": 64 * 1024 * 1024,
    }

    def __init__(self, year=None, skip_existing=False, limit=None, *args, **kwargs):
        super().__init__(*args, **kwargs)
        if year is not None:
            years = set()
            for part in str(year).split(","):
                part = part.strip()
                if not part:
                    continue
                try:
                    years.add(int(part))
                except ValueError as exc:
                    raise ValueError(f"Invalid year filter {part!r}; expected 4-digit year(s)") from exc
            self.years = years or None
        else:
            self.years = None
        self.skip_existing = _as_bool(skip_existing, default=False)
        self.limit = int(limit) if limit is not None else None
        self._existing_dates: set[date] | None = None

    def _get_existing_dates(self) -> set[date]:
        if self._existing_dates is not None:
            return self._existing_dates
        if not self.skip_existing:
            self._existing_dates = set()
            return self._existing_dates

        database_url = self.settings.get("DATABASE_URL")
        if not database_url:
            self._existing_dates = set()
            return self._existing_dates

        local_day = func.date(func.timezone("Europe/Athens", TransformerCurtailment.ts))
        stmt = select(local_day).distinct()
        engine = create_engine(database_url, pool_pre_ping=True)
        try:
            with engine.connect() as conn:
                self._existing_dates = {row[0] for row in conn.execute(stmt) if row[0] is not None}
        finally:
            engine.dispose()

        self.logger.info(
            "Loaded %d existing curtailment report date(s) from transformer_curtailments",
            len(self._existing_dates),
        )
        return self._existing_dates

    @staticmethod
    def _extract_label_year(label: str, href: str) -> int | None:
        match = YEAR_RE.search(label)
        if match:
            return int(match.group(1))
        # Fall back to filename portion of URL (ignore WordPress /uploads/YYYY/MM/ upload date).
        filename = href.rsplit("/", 1)[-1]
        match = YEAR_RE.search(filename)
        if match:
            return int(match.group(1))
        return None

    def parse(self, response):
        link_nodes = response.xpath(self.EXCEL_LINK_XPATH)
        if not link_nodes:
            link_nodes = response.xpath(self.FALLBACK_LINK_XPATH)

        if not link_nodes:
            self.logger.error("No curtailment Excel links found on %s", response.url)
            return

        seen_urls = set()
        targets = []
        for node in link_nodes:
            href = node.xpath("./@href").get()
            if not href:
                continue
            url = response.urljoin(href.strip())
            if url in seen_urls:
                continue
            seen_urls.add(url)

            label = clean_text(" ".join(node.xpath(".//p//text()").getall())) or clean_text(
                " ".join(node.xpath(".//text()").getall())
            ) or url.rsplit("/", 1)[-1]

            if self.years is not None:
                link_year = self._extract_label_year(label, url)
                if link_year is not None and link_year not in self.years:
                    continue

            targets.append((label, url))

        if self.limit is not None:
            targets = targets[: self.limit]

        self.logger.info(
            "Found %d DEDDIE curtailment workbook(s) to download from %s",
            len(targets),
            response.url,
        )
        for label, url in targets:
            yield scrapy.Request(
                url=url,
                callback=self.parse_workbook,
                cb_kwargs={"label": label},
            )

    @staticmethod
    def _locate_columns(header: list) -> dict:
        """Identify metadata and quarter-hour columns from a sheet header row."""
        aa_idx = None
        power_idx = None
        power_is_mw = False
        sub_idx = None
        tf_idx = None
        line_idx = None
        time_cols: list[tuple[int, time]] = []

        for idx, cell in enumerate(header):
            parsed_time = _parse_time_header(cell)
            if parsed_time is not None:
                time_cols.append((idx, parsed_time))
                continue

            norm = normalize_greek_name(cell)
            if not norm:
                continue
            compact = norm.replace(" ", "")

            if aa_idx is None and compact == "ΑΑ":
                aa_idx = idx
            elif power_idx is None and "ΙΣΧΥΣ" in norm:
                power_idx = idx
                raw_upper = str(cell).upper()
                power_is_mw = "MW" in raw_upper and "KW" not in raw_upper
            elif sub_idx is None and (norm.startswith("Υ Σ") or "ΥΠΟΣΤΑΘΜ" in norm):
                sub_idx = idx
            elif tf_idx is None and (norm.startswith("ΜΣ") or "ΜΕΤΑΣΧΗΜΑΤΙΣΤ" in norm):
                tf_idx = idx
            elif line_idx is None and "ΓΡΑΜΜΗ" in norm:
                line_idx = idx

        return {
            "aa_idx": aa_idx,
            "power_idx": power_idx,
            "power_is_mw": power_is_mw,
            "sub_idx": sub_idx,
            "tf_idx": tf_idx,
            "line_idx": line_idx,
            "time_cols": time_cols,
        }

    @classmethod
    def _find_header_row(cls, rows_iter, max_scan_rows=10):
        """Scan up to ``max_scan_rows`` to find the table header row."""
        for _ in range(max_scan_rows):
            try:
                row = next(rows_iter)
            except StopIteration:
                return None, None
            row_list = list(row)
            cols = cls._locate_columns(row_list)
            if len(cols["time_cols"]) >= 4:
                return row_list, cols
            if (
                cols["aa_idx"] is not None
                and cols["power_idx"] is not None
                and (cols["sub_idx"] is not None or cols["tf_idx"] is not None)
            ):
                return row_list, cols
        return None, None

    @staticmethod
    def _parse_master_sheet(rows_iter, cols: dict) -> dict[int, tuple[float, str | None, str | None]]:
        """Build ``Α/Α -> (power_mw, substation_name, transformer_name)`` from a 2024 master sheet."""
        aa_idx = cols["aa_idx"]
        power_idx = cols["power_idx"]
        sub_idx = cols["sub_idx"]
        tf_idx = cols["tf_idx"]
        power_scale = 1.0 if cols["power_is_mw"] else 1.0 / 1000.0

        lookup: dict[int, tuple[float, str | None, str | None]] = {}
        for row in rows_iter:
            if aa_idx >= len(row) or power_idx >= len(row):
                continue
            aa = to_int(row[aa_idx])
            power_raw = to_float(row[power_idx])
            if aa is None or power_raw is None or power_raw <= 0:
                continue
            sub_name = clean_text(row[sub_idx]) if sub_idx is not None and sub_idx < len(row) else None
            tf_name = clean_text(row[tf_idx]) if tf_idx is not None and tf_idx < len(row) else None
            if not sub_name and not tf_name:
                continue
            lookup[aa] = (power_raw * power_scale, sub_name, tf_name)
        return lookup

    def _parse_daily_sheet(
        self,
        sheet_name: str,
        report_date: date,
        rows_iter,
        cols: dict,
        master_lookup: dict[int, tuple[float, str | None, str | None]],
    ) -> list[dict]:
        """Aggregate a daily sheet into per-(substation_name, transformer_name) quarter-hour entries."""
        aa_idx = cols["aa_idx"]
        power_idx = cols["power_idx"]
        sub_idx = cols["sub_idx"]
        tf_idx = cols["tf_idx"]
        line_idx = cols["line_idx"]
        power_scale = 1.0 if cols["power_is_mw"] else 1.0 / 1000.0

        use_master = power_idx is None or (sub_idx is None and tf_idx is None)
        if use_master and not master_lookup:
            self.logger.warning(
                "Sheet %r lacks power/substation columns and no master sheet was found; skipping",
                sheet_name,
            )
            return []

        # Convert local Europe/Athens quarter headers to UTC, skipping nonexistent DST gap times.
        utc_time_cols: list[tuple[int, datetime]] = []
        seen_ts = set()
        for col_idx, local_t in cols["time_cols"]:
            utc_dt = athens_local_to_utc(report_date, local_t)
            if utc_dt is None or utc_dt in seen_ts:
                continue
            seen_ts.add(utc_dt)
            utc_time_cols.append((col_idx, utc_dt))

        if not utc_time_cols:
            return []

        data_rows = [row for row in rows_iter if any(v is not None for v in row[:10])]
        if not data_rows:
            return []

        # Detect swapped Υ/Σ ΥΤ/ΜΤ <-> Γραμμή ΜΤ columns (observed in 13.07.2025).
        if not use_master and sub_idx is not None and line_idx is not None:
            sample = data_rows[:50]
            sub_feeder_hits = sum(
                1
                for r in sample
                if sub_idx < len(r) and r[sub_idx] is not None and FEEDER_VALUE_RE.match(str(r[sub_idx]))
            )
            line_feeder_hits = sum(
                1
                for r in sample
                if line_idx < len(r) and r[line_idx] is not None and FEEDER_VALUE_RE.match(str(r[line_idx]))
            )
            if sub_feeder_hits > len(sample) * 0.5 and line_feeder_hits < sub_feeder_hits:
                self.logger.warning(
                    "Detected swapped Υ/Σ ΥΤ/ΜΤ and Γραμμή ΜΤ columns in sheet %r; swapping back",
                    sheet_name,
                )
                sub_idx, line_idx = line_idx, sub_idx

        n_quarters = len(utc_time_cols)
        # (substation_name, transformer_name) -> (power_mw_per_quarter, plant_count_per_quarter)
        totals: dict[tuple[str | None, str | None], tuple[list[float], list[int]]] = {}

        for row in data_rows:
            row_len = len(row)
            if use_master:
                if aa_idx is None or aa_idx >= row_len:
                    continue
                aa = to_int(row[aa_idx])
                if aa is None or aa not in master_lookup:
                    continue
                power_mw, sub_name, tf_name = master_lookup[aa]
            else:
                if power_idx >= row_len:
                    continue
                power_raw = to_float(row[power_idx])
                if power_raw is None or power_raw <= 0:
                    continue
                power_mw = power_raw * power_scale
                sub_name = clean_text(row[sub_idx]) if sub_idx is not None and sub_idx < row_len else None
                tf_name = clean_text(row[tf_idx]) if tf_idx is not None and tf_idx < row_len else None
                if not sub_name and not tf_name:
                    continue

            key = (sub_name, tf_name)
            bucket = totals.get(key)
            if bucket is None:
                bucket = ([0.0] * n_quarters, [0] * n_quarters)
                totals[key] = bucket
            power_arr, count_arr = bucket

            for q_pos, (col_idx, _ts) in enumerate(utc_time_cols):
                if col_idx >= row_len:
                    continue
                frac = _parse_injection_fraction(row[col_idx])
                if frac is not None and frac < 1.0:
                    power_arr[q_pos] += power_mw * (1.0 - frac)
                    count_arr[q_pos] += 1

        entries = []
        for (sub_name, tf_name), (power_arr, count_arr) in totals.items():
            quarters = [
                {
                    "ts": utc_dt,
                    "curtailed_power_mw": round(power_arr[q_pos], 6),
                    "curtailed_plant_count": count_arr[q_pos],
                }
                for q_pos, (_col_idx, utc_dt) in enumerate(utc_time_cols)
            ]
            entries.append(
                {
                    "substation_name": sub_name,
                    "transformer_name": tf_name,
                    "quarters": quarters,
                }
            )
        return entries

    def parse_workbook(self, response, label: str):
        existing_dates = self._get_existing_dates()
        self.logger.info(
            "Parsing DEDDIE curtailment workbook %r (%d bytes) from %s",
            label,
            len(response.body),
            response.url,
        )

        wb = openpyxl.load_workbook(io.BytesIO(response.body), read_only=True, data_only=True)
        try:
            master_lookup: dict[int, tuple[float, str | None, str | None]] = {}
            days_yielded = 0

            for sheet_name in wb.sheetnames:
                ws = wb[sheet_name]
                rows_iter = ws.iter_rows(values_only=True)
                header, cols = self._find_header_row(rows_iter)
                if header is None or cols is None:
                    self.logger.warning(
                        "Could not detect header row in sheet %r of %s; skipping",
                        sheet_name,
                        response.url,
                    )
                    continue

                if not cols["time_cols"]:
                    master_lookup = self._parse_master_sheet(rows_iter, cols)
                    self.logger.info(
                        "Loaded %d master RES plant records from sheet %r (%s)",
                        len(master_lookup),
                        sheet_name,
                        label,
                    )
                    continue

                report_date = _parse_sheet_date(sheet_name)
                if report_date is None:
                    self.logger.warning(
                        "Could not parse report date from sheet name %r in %s; skipping",
                        sheet_name,
                        response.url,
                    )
                    continue

                if self.years is not None and report_date.year not in self.years:
                    continue
                if report_date in existing_dates:
                    self.logger.debug("Skipping already-ingested date %s (%r)", report_date, sheet_name)
                    continue

                entries = self._parse_daily_sheet(
                    sheet_name=sheet_name,
                    report_date=report_date,
                    rows_iter=rows_iter,
                    cols=cols,
                    master_lookup=master_lookup,
                )
                if not entries:
                    continue

                days_yielded += 1
                loader = TransformerCurtailmentDayLoader()
                loader.add_value("report_date", report_date)
                loader.add_value("source_url", response.url)
                loader.add_value("sheet_name", sheet_name)
                loader.add_value("entries", entries)
                yield loader.load_item()

            self.logger.info(
                "Finished workbook %r: yielded %d daily curtailment sheet(s)",
                label,
                days_yielded,
            )
        finally:
            wb.close()
