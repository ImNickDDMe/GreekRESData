"""
Shared parsing, geometry (EWKT), and Greek name matching helpers used across
items, pipelines, and spiders.
"""

from datetime import date, datetime, time, timezone
from difflib import SequenceMatcher
import math
import re
import unicodedata
from zoneinfo import ZoneInfo

from shapely import force_2d
from shapely.errors import ShapelyError
from shapely.geometry import MultiPoint, MultiPolygon, Point, Polygon, shape

ATHENS_TZ = ZoneInfo("Europe/Athens")

# Values RAE/DEDDIE use as "no value" in free-text fields.
NULL_PLACEHOLDERS = {"", "-", "--", "none", "null", "n/a"}

# Unify Latin letters that visually duplicate Greek uppercase letters (common
# in DEDDIE spreadsheets for Roman numerals like "I"/"II" and abbreviations).
_LATIN_TO_GREEK_HOMOGLYPHS = str.maketrans(
    {
        "A": "Α",
        "B": "Β",
        "E": "Ε",
        "Z": "Ζ",
        "H": "Η",
        "I": "Ι",
        "K": "Κ",
        "M": "Μ",
        "N": "Ν",
        "O": "Ο",
        "P": "Ρ",
        "T": "Τ",
        "Y": "Υ",
        "X": "Χ",
    }
)
_MS_PREFIX_RE = re.compile(r"Μ\s*[/.\-]\s*Σ")
_MS_UNIT_NORM_RE = re.compile(r"ΜΣ\s*[/.\-]?\s*0*(\d+)")
_MS_UNIT_EXTRACT_RE = re.compile(r"ΜΣ(\d+)")
_TRAILING_NUM_RE = re.compile(r"(?:^|\s)0*(\d+)$")
_NON_ALNUM_RE = re.compile(r"[^\w\s]+", re.UNICODE)


# ---------------------------------------------------------------------------
# Input parsing helpers. Returning None drops the value inside MapCompose.
# ---------------------------------------------------------------------------

def clean_text(value):
    """Strip, collapse internal whitespace and nullify placeholder strings."""
    if value is None:
        return None
    text = re.sub(r"\s+", " ", str(value)).strip()
    return None if text.lower() in NULL_PLACEHOLDERS else text


def to_int(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def to_float(value):
    if isinstance(value, str):
        value = value.replace(",", ".").strip()
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def to_date(value):
    """Parse ISO dates ('YYYY-MM-DD', optionally followed by a time / 'Z')."""
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value).strip()[:10])
    except (TypeError, ValueError):
        return None


def to_pvgis_datetime(value):
    """Parse PVGIS hourly timestamps (ISO-8601 or legacy 'YYYYMMDD:HHMM') into UTC datetimes."""
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if value is None:
        return None
    raw = str(value).strip()
    try:
        dt = datetime.fromisoformat(raw)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        pass
    try:
        return datetime.strptime(raw, "%Y%m%d:%H%M").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def athens_local_to_utc(report_date: date, local_time: time) -> datetime | None:
    """
    Convert a Greek local ``(date, time)`` in ``Europe/Athens`` to a UTC
    timezone-aware ``datetime``.

    Returns ``None`` for nonexistent wall-clock times during the spring-forward
    DST gap (e.g. ``03:00``–``03:45`` on the last Sunday of March) so they
    cannot collide with ``04:00``–``04:45`` after UTC conversion.
    """
    naive = datetime.combine(report_date, local_time)
    local_dt = naive.replace(tzinfo=ATHENS_TZ)
    utc_dt = local_dt.astimezone(timezone.utc)
    if utc_dt.astimezone(ATHENS_TZ).replace(tzinfo=None) != naive:
        return None
    return utc_dt


# ---------------------------------------------------------------------------
# Geometry / EWKT helpers (backed by Shapely)
# ---------------------------------------------------------------------------

def point_to_ewkt(coords, srid=4326):
    """
    Convert a ``{"longitude": ..., "latitude": ...}`` dict, ``(lon, lat)``
    pair, or GeoJSON Point to POINT EWKT, matching the PostGIS column type
    ``geometry(POINT, 4326)``.
    """
    if isinstance(coords, dict):
        if coords.get("type") == "Point":
            try:
                geom = force_2d(shape(coords))
            except (ShapelyError, TypeError, ValueError, KeyError, IndexError):
                return None
            if (
                not isinstance(geom, Point)
                or geom.is_empty
                or not (math.isfinite(geom.x) and math.isfinite(geom.y))
            ):
                return None
            return f"SRID={srid};{geom.wkt}"
        raw_lon = coords.get("longitude")
        raw_lat = coords.get("latitude")
    elif isinstance(coords, (list, tuple)) and len(coords) >= 2:
        raw_lon, raw_lat = coords[0], coords[1]
    else:
        return None

    lon = to_float(raw_lon)
    lat = to_float(raw_lat)
    if lon is None or lat is None or not (math.isfinite(lon) and math.isfinite(lat)):
        return None
    return f"SRID={srid};{Point(lon, lat).wkt}"


def geojson_to_ewkt(geometry, srid=4326):
    """
    Convert a GeoJSON Polygon/MultiPolygon to MULTIPOLYGON EWKT, matching the
    PostGIS column type ``geometry(MULTIPOLYGON, 4326)``. Polygons are promoted
    to single-part multipolygons and 3D coordinates are stripped to 2D.
    """
    if not isinstance(geometry, dict):
        return None
    try:
        geom = force_2d(shape(geometry))
    except (ShapelyError, TypeError, ValueError, KeyError, IndexError):
        return None
    if geom.is_empty:
        return None
    if isinstance(geom, Polygon):
        geom = MultiPolygon([geom])
    elif not isinstance(geom, MultiPolygon):
        return None
    return f"SRID={srid};{geom.wkt}"


def geojson_geometry_to_ewkt(geometry, srid=4326):
    """
    Convert any GeoJSON geometry (e.g. Polygon/MultiPolygon for PV/wind/biomass
    or Point/MultiPoint for hydro) to 2D EWKT matching ``geometry(GEOMETRY, 4326)``.

    Single-part ``Polygon`` and ``Point`` geometries are promoted to
    ``MultiPolygon`` and ``MultiPoint`` for consistency with RAE WFS layers.
    """
    if not isinstance(geometry, dict):
        return None
    try:
        geom = force_2d(shape(geometry))
    except (ShapelyError, TypeError, ValueError, KeyError, IndexError):
        return None
    if geom.is_empty:
        return None
    if isinstance(geom, Polygon):
        geom = MultiPolygon([geom])
    elif isinstance(geom, Point):
        geom = MultiPoint([geom])
    return f"SRID={srid};{geom.wkt}"


# ---------------------------------------------------------------------------
# Greek name normalization & fuzzy matching helpers
# ---------------------------------------------------------------------------

def normalize_greek_name(value: str | None) -> str | None:
    """
    Canonicalize a Greek substation/transformer name for non-byte-for-byte
    matching: strips diacritics (tonos/dialytika), uppercases (unifying ς/σ),
    maps Latin homoglyphs to Greek, normalizes ``Μ/Σ 01`` -> ``ΜΣ1``, and
    collapses punctuation/whitespace.
    """
    if value is None:
        return None
    decomposed = unicodedata.normalize("NFD", str(value))
    stripped = "".join(ch for ch in decomposed if unicodedata.category(ch) != "Mn")
    text = stripped.upper().translate(_LATIN_TO_GREEK_HOMOGLYPHS)
    text = _MS_PREFIX_RE.sub("ΜΣ", text)
    text = _MS_UNIT_NORM_RE.sub(r"ΜΣ\1", text)
    text = _NON_ALNUM_RE.sub(" ", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text or None


def compact_name(normalized: str | None) -> str | None:
    return normalized.replace(" ", "") if normalized else None


def extract_transformer_units(normalized: str | None) -> tuple[str, ...]:
    """
    Extract all distinct transformer unit numbers in order of appearance.

    Handles both single-unit names (e.g. ``ΒΟΛΟΣ ΒΙΠΕ ΜΣ1`` or ``1`` -> ``('1',)``)
    and combined/parallel DEDDIE records (e.g. ``ΣΥΝΟΛΟ ΑΚΤΙΟ ΜΣ2 ΑΚΤΙΟ ΜΣ1``
    -> ``('2', '1')``).
    """
    if not normalized:
        return ()
    units = list(dict.fromkeys(_MS_UNIT_EXTRACT_RE.findall(normalized)))
    if units:
        return tuple(units)
    match = _TRAILING_NUM_RE.search(normalized)
    if match:
        return (match.group(1),)
    return ()


def extract_transformer_unit(normalized: str | None) -> str | None:
    """Extract the primary transformer unit number (e.g. '1' from 'ΒΟΛΟΣ ΒΙΠΕ ΜΣ1' or '1')."""
    units = extract_transformer_units(normalized)
    return units[0] if units else None


def _token_sorted(normalized: str) -> str:
    return " ".join(sorted(normalized.split()))


def best_fuzzy_match(query: str, candidates: list[tuple[str, object]], threshold: float):
    """
    Return the unique highest-scoring candidate with similarity >= threshold, or None.

    Compares both direct string similarity and token-sorted similarity so
    word-order variants (e.g. ``ΛΑΡΙΣΑ ΚΥΤ`` vs ``ΚΥΤ ΛΑΡΙΣΑΣ``) match cleanly.
    """
    q_sorted = _token_sorted(query)
    best_score = 0.0
    best_payload = None
    tied = False
    for cand_text, payload in candidates:
        score = max(
            SequenceMatcher(None, query, cand_text).ratio(),
            SequenceMatcher(None, q_sorted, _token_sorted(cand_text)).ratio(),
        )
        if score > best_score:
            best_score = score
            best_payload = payload
            tied = False
        elif score == best_score and payload != best_payload:
            tied = True
    if best_score >= threshold and not tied:
        return best_payload
    return None
