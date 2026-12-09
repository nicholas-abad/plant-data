#!/usr/bin/env python3
"""Build unified plant coordinate crosswalk from all generation sources.

Produces a single parquet file mapping every unique plant name (from EIA,
ENTSOE, NPP, ONS, OE, OCCTO, CHILE) to coordinates, with an audit trail of
how each was matched.

Pipeline:
  1. Pull distinct plant names from each generation table in Neon
  2. Load reference databases (GEM CSV, GPPD from Neon)
  3. Direct matching (OE embedded coords)
  4. Rapidfuzz matching against GEM + GPPD (unmatched only)
  5. LLM matching via GeminiNameMatcher (unmatched only)
  6. Save unified_plant_crosswalk.parquet

Usage:
    cd data/plant-data
    python -m src.build_crosswalk                       # run full pipeline
    python -m src.build_crosswalk --no-llm              # skip LLM step
    python -m src.build_crosswalk --force               # rebuild from scratch
    python -m src.build_crosswalk --sources CHILE       # run only for CHILE (appends to existing)
    python -m src.build_crosswalk --sources OCCTO NPP   # run for specific sources
"""

import os
import sys
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from loguru import logger
from rapidfuzz import fuzz, process
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

from .plant_name_matchers import (
    CandidateRetriever,
    GeminiNameMatcher,
    build_norm_index,
    normalize_for_comparison,
    normalize_gppd_name,
    validate_match,
)
from . import gem_reference as gemref
from . import conversion_boundaries, eia_gem_ids, eia_unit_map, entsoe_unit_map, occto_unit_map, oe_unit_map, reviewed_unit_map
from .unit_gem_map import COLUMNS as UNIT_MAP_COLUMNS
from .unit_gem_map import check_reviewed
from .reviewed_unit_map import METHOD as REVIEWED_UNIT
from .unit_gem_map import MAP_FILE as UNIT_MAP_FILE
from .ct_gem_crosswalk import ct_gem_links_frame
from .gem_external_ids import eia_plant_locations, load_snapshot
from .utils import get_crosswalk_dir, validate_coordinates

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
OUTPUT_DIR = get_crosswalk_dir()
OUTPUT_FILE = OUTPUT_DIR / "unified_plant_crosswalk.parquet"

GPPD_CSV = get_crosswalk_dir() / "global_power_plant_database.csv"
EIA_LOOKUP_CSV = get_crosswalk_dir() / "eia_plant_lookup.csv"
# HJKS unit list (scripts/fetch_hjks_units.py) — authoritative Japanese unit
# rated outputs (認可出力) keyed by 発電所コード, the same plant-code
# namespace occto_generation_data carries.
HJKS_CSV = get_crosswalk_dir() / "hjks_units.csv"

# Rapidfuzz thresholds (same as notebook / dashboard)
GEM_THRESHOLD = 80
GPPD_THRESHOLD = 80
# Fuzzy hits at/above this score are trusted outright; only the marginal
# band (THRESHOLD..TRUST) is additionally gated by validate_match. Exact
# containment as a hard gate on ALL hits rejected true one-letter
# transliteration variants ("Vindhyachal"/"Vindhyanchal" scores ~96) —
# while the documented false positives score in the 80s ("BHADRA HPS" →
# "Bhandara power station" ≈ 86) and stay guarded.
VALIDATE_TRUST_SCORE = 90

# Country filters for each source when querying GPPD / GEM
SOURCE_COUNTRIES = {
    # CT is matched by its own lane (match_ct) — empty config on purpose so the
    # generic stages can never pull a global candidate pool for it.
    "CT": {},
    "NPP": {"gppd": "IND", "gem": "India"},
    "ENTSOE": {
        "gppd_countries": [
            "AUT",
            "BEL",
            "BGR",
            "HRV",
            "CZE",
            "DNK",
            "EST",
            "FIN",
            "FRA",
            "DEU",
            "GRC",
            "HUN",
            "IRL",
            "ITA",
            "LVA",
            "LTU",
            "LUX",
            "NLD",
            "POL",
            "PRT",
            "ROU",
            "SVK",
            "SVN",
            "ESP",
            "SWE",
            "GBR",
            "NOR",
            "CHE",
            "SRB",
            "BIH",
            "MNE",
            "MKD",
            "ALB",
            "XKX",
        ],
        "gem_countries": [
            "Albania",
            "Austria",
            "Belgium",
            "Bosnia and Herzegovina",
            "Bulgaria",
            "Croatia",
            "Czech Republic",
            "Denmark",
            "Estonia",
            "Finland",
            "France",
            "Germany",
            "Greece",
            "Hungary",
            "Ireland",
            "Italy",
            "Kosovo",
            "Latvia",
            "Lithuania",
            "Luxembourg",
            "Montenegro",
            "Netherlands",
            "North Macedonia",
            "Norway",
            "Poland",
            "Portugal",
            "Romania",
            "Serbia",
            "Slovakia",
            "Slovenia",
            "Spain",
            "Sweden",
            "Switzerland",
            "United Kingdom",
        ],
    },
    "EIA": {"gppd": "USA", "gem": "United States"},
    "ONS": {"gppd": "BRA", "gem": "Brazil"},
    "OE": {"gppd": "AUS", "gem": "Australia"},
    "OCCTO": {"gppd": "JPN", "gem": "Japan"},
    "CHILE": {"gppd": "CHL", "gem": "Chile"},
}

# ENTSO-E bidding-zone/TSO area code → reference-DB country labels. ENTSO-E is
# the one source spanning many countries, and matching its units against a
# Europe-wide candidate pool produced provably-wrong cross-border matches
# (Kosovo coal units → a German solar farm; Czech units → plants in NL/NO;
# Hungary's Mátra → Bulgaria's Maritsa 3 — 8 rows nulled in prod 2026-08-01).
# Candidates are now drawn ONLY from the unit's own country. GEM keys on
# country names ("Czech Republic", not "Czechia"); GPPD on ISO-3166 alpha-3
# EXCEPT Kosovo, which GPPD codes as "KOS" (not XKX — XKX matches nothing).
# pull_plant_names fails loudly on an area code missing here, so a new TSO
# area cannot silently fall back to Europe-wide matching.
ENTSOE_AREA_COUNTRIES: dict[str, dict[str, str]] = {
    "AT": {"gem": "Austria", "gppd": "AUT"},
    "BA": {"gem": "Bosnia and Herzegovina", "gppd": "BIH"},
    "BE": {"gem": "Belgium", "gppd": "BEL"},
    "BG": {"gem": "Bulgaria", "gppd": "BGR"},
    "CY": {"gem": "Cyprus", "gppd": "CYP"},
    "CZ": {"gem": "Czech Republic", "gppd": "CZE"},
    "DE_50HZ": {"gem": "Germany", "gppd": "DEU"},
    "DE_AMPRION": {"gem": "Germany", "gppd": "DEU"},
    "DE_TENNET": {"gem": "Germany", "gppd": "DEU"},
    "DE_TRANSNET": {"gem": "Germany", "gppd": "DEU"},
    "DK_CA": {"gem": "Denmark", "gppd": "DNK"},
    "EE": {"gem": "Estonia", "gppd": "EST"},
    "ES": {"gem": "Spain", "gppd": "ESP"},
    "FI": {"gem": "Finland", "gppd": "FIN"},
    "FR": {"gem": "France", "gppd": "FRA"},
    "GB": {"gem": "United Kingdom", "gppd": "GBR"},
    "GB_NIR": {"gem": "United Kingdom", "gppd": "GBR"},
    "GE": {"gem": "Georgia", "gppd": "GEO"},
    "GR": {"gem": "Greece", "gppd": "GRC"},
    "HR": {"gem": "Croatia", "gppd": "HRV"},
    "HU": {"gem": "Hungary", "gppd": "HUN"},
    "IE": {"gem": "Ireland", "gppd": "IRL"},
    "IT": {"gem": "Italy", "gppd": "ITA"},
    "LT": {"gem": "Lithuania", "gppd": "LTU"},
    "LU": {"gem": "Luxembourg", "gppd": "LUX"},
    "LV": {"gem": "Latvia", "gppd": "LVA"},
    "MD": {"gem": "Moldova", "gppd": "MDA"},
    "ME": {"gem": "Montenegro", "gppd": "MNE"},
    "MK": {"gem": "North Macedonia", "gppd": "MKD"},
    "NL": {"gem": "Netherlands", "gppd": "NLD"},
    "NO": {"gem": "Norway", "gppd": "NOR"},
    "PL": {"gem": "Poland", "gppd": "POL"},
    "PT": {"gem": "Portugal", "gppd": "PRT"},
    "RO": {"gem": "Romania", "gppd": "ROU"},
    "RS": {"gem": "Serbia", "gppd": "SRB"},
    "SE": {"gem": "Sweden", "gppd": "SWE"},
    "SI": {"gem": "Slovenia", "gppd": "SVN"},
    "SK": {"gem": "Slovakia", "gppd": "SVK"},
    "XK": {"gem": "Kosovo", "gppd": "KOS"},
}

# Columns in the output
OUTPUT_COLUMNS = [
    "plant_name",
    "plant_code",
    "source_system",
    "latitude",
    "longitude",
    "ref_source",
    "matching_method",
    "confidence",
    "ref_matched_name",
    "reasoning",
    "coal_type",
    "combustion_tech",
    "capacity_mw",
    # Where capacity_mw came from when it did NOT come from the coordinate
    # match: 'HJKS' for OCCTO rated-output overrides. Null = capacity is the
    # ref_source (GEM/GPPD) figure, or absent.
    "capacity_source",
    "state",
    "sector",
    # --- GEM identity (2026-08-30: GEM's API is the sole reference) ---------
    "gem_location_id",  # L… — the plant's permanent GEM identity, or NULL
    "gem_unit_id",  # G… — only where it comes for free (NPP-GIPT)
    "not_in_gem",  # True = a person decided GEM has no record of this plant
    "source_country",  # GEM country naming; the country guard compares this
    # Human decisions live on the row and survive rebuilds (tier 0 re-emits them)
    "decided_by",
    "decided_on",
    "note",
    "override_reason",  # required to keep a cross-country link
    "gem_name_at_decision",
    "gem_country_at_decision",
    # Pipeline hints for the reviewer, blank once decided
    "candidate_1_id",
    "candidate_1_name",
    "candidate_1_score",
    "candidate_2_id",
    "candidate_2_name",
    "candidate_2_score",
    "candidate_3_id",
    "candidate_3_name",
    "candidate_3_score",
]

# matching_method values a human (or the one-off cutover) writes; the rebuild
# re-emits such rows' link columns untouched.
HUMAN_METHODS = {"manual", "legacy"}
# Decisions whose displayed values are re-derived from GEM on every rebuild
# (legacy rows instead carry frozen values).
# gem-eia-id: linked by the EIA plant code GEM records (src/eia_gem_ids.py).
DERIVED_METHODS = {"manual", "gppd-geo", eia_gem_ids.METHOD}
# Values a frozen (legacy) row carries verbatim across rebuilds — the whole
# point of grandfathering: the pipeline cannot reproduce them (they came from
# Gemini or an older GEM release), so tier 0 must carry them, not just the link.
FROZEN_VALUE_COLUMNS = [
    "latitude",
    "longitude",
    "ref_source",
    "ref_matched_name",
    "coal_type",
    "combustion_tech",
    "capacity_mw",
    "capacity_source",
    "state",
    "sector",
]
LINK_COLUMNS = [
    "gem_location_id",
    "gem_unit_id",
    "not_in_gem",
    "matching_method",
    "decided_by",
    "decided_on",
    "note",
    "override_reason",
    "gem_name_at_decision",
    "gem_country_at_decision",
]

NPP_GIPT_CSV = get_crosswalk_dir() / "NPP_GIPT_crosswalk (1).csv"
# Our reviewed corrections to the GIPT file, one row per DGR (plant, unit):
# units GIPT misses (a DGR plant renamed after the file was made) or places on
# a GEM unit that does not exist. A row here replaces GIPT's row for that unit.
NPP_REVIEWED_CSV = get_crosswalk_dir() / "npp_unit_gem_map_reviewed.csv"


def _parse_gem_capacity(val) -> float | None:
    """Parse GEM `Capacity` values like '660.0 MW' → float MW. None if unparseable."""
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val) if pd.notna(val) else None
    if not isinstance(val, str):
        return None
    s = val.strip().lower().replace("mw", "").strip()
    try:
        return float(s) if s else None
    except ValueError:
        return None


# NPP plant names contain technology suffixes that reveal whether they're coal,
# hydro, gas, nuclear, etc. The crosswalk's GEM matcher pulls coal-fuel rows from
# GEM and attaches their `capacity_mw` / `coal_type` / `combustion_tech` to any
# matching plant — including NPP hydro/gas plants that fuzzy-match to a coal
# plant with a similar name (e.g. "BHADRA HPS" → "Bhandara power station").
# This regex catches the obvious non-coal NPP suffixes so we can suppress coal
# metadata attribution.
import re as _re_npp  # noqa: E402  # placed here to keep the regex co-located with the docstring above

_NPP_NON_COAL_SUFFIX = _re_npp.compile(
    r"(?:^|[\s\W])(?:HPS|HEP|HEPP|CCPP|OCGT|CCGT|GT-?\d|NUCLEAR|NPP|"
    r"WIND|SOLAR|PV|HYDRO|HYDEL|RES)(?:$|[\s\W])",
    _re_npp.IGNORECASE,
)


def _npp_suppress_coal_metadata(plant_name, npp_fuel) -> bool:
    """Should coal metadata be withheld from this NPP plant's match?

    The DGR-2 source's own fuel section (npp_generation.fuel_type, carried on
    the pulled frame as npp_fuel) is authoritative when present: THERMAL is
    the coal/lignite section, anything else is hydro/nuclear/gas/diesel. Only
    fuel-less plants (the type-less Bhutan-import section) fall back to the
    name heuristic.
    """
    if isinstance(npp_fuel, str) and npp_fuel.strip():
        return npp_fuel.strip().upper() != "THERMAL"
    return _is_npp_likely_non_coal(plant_name)


def _iter_match_groups(unmatched: pd.DataFrame):
    """Yield (source, label, sub_df, gem_country, gppd_countries) work units.

    Every source is one unit matched against its configured country refs —
    except ENTSO-E, which spans ~37 areas and is split into one unit per
    country so candidates can never come from another country (the
    cross-border LLM mismatch class: Kosovo units → German solar farm).
    """
    for source in unmatched["source_system"].unique():
        src_plants = unmatched[unmatched["source_system"] == source]
        if src_plants.empty:
            continue
        if source == "ENTSOE" and "ref_gem_country" in src_plants.columns:
            for gem_country, sub in src_plants.groupby("ref_gem_country"):
                gppd_country = sub["ref_gppd_country"].iloc[0]
                yield (
                    source,
                    f"{source}/{gem_country}",
                    sub,
                    gem_country,
                    [gppd_country],
                )
        else:
            cfg = SOURCE_COUNTRIES.get(source, {})
            gppd_countries = cfg.get("gppd_countries") or (
                [cfg["gppd"]] if cfg.get("gppd") else None
            )
            yield source, source, src_plants, None, gppd_countries


def _is_npp_likely_non_coal(plant_name) -> bool:
    """True when an NPP plant's name has a non-coal technology suffix."""
    if not isinstance(plant_name, str):
        return False
    return bool(_NPP_NON_COAL_SUFFIX.search(plant_name))


_LLM_SCORE_SUFFIX = _re_npp.compile(r"\s*\(score:\s*\d+(?:\.\d+)?\)\s*$")


def _clean_llm_match(match: str) -> tuple[str | None, str]:
    """Split an LLM match like 'GEM: Foo power station (score: 95)'.

    Returns (source_from_prefix, cleaned_name). The prefix is authoritative
    for the reference source (the model's separate `source` field sometimes
    says 'Crosswalk' or differs in case); the '(score: N)' suffix is echoed
    candidate formatting, not part of the plant name — both used to cause
    silent coordinate-lookup misses.
    """
    source = None
    name = match.strip()
    for prefix in ("GEM: ", "GPPD: "):
        if name.startswith(prefix):
            source = prefix[:-2]
            name = name[len(prefix) :]
            break
    name = _LLM_SCORE_SUFFIX.sub("", name).strip()
    return source, name


def _normalize_confidence(confidence) -> str | None:
    """Lowercase free-form LLM confidence ('High' → 'high')."""
    return confidence.strip().lower() if isinstance(confidence, str) else None


def _usable_llm_match(match, confidence) -> bool:
    """True only for a non-empty STRING match at high/medium confidence.

    The isinstance check is load-bearing: `match` is parsed.get("match") —
    any JSON type. A truthy non-string (dict/list/number from a malformed
    response) would reach _clean_llm_match's .strip() and raise
    AttributeError, propagating out of match_llm and discarding every match
    accumulated in a paid run. A non-string match is unusable → the plant
    falls through to unmatched.
    """
    return isinstance(match, str) and bool(match) and confidence in ("high", "medium")


def _norm_npp_name(name) -> str:
    """Whitespace/case-insensitive key for matching DGR plant names.

    The manually-curated NPP_GIPT crosswalk carries irregular spacing in
    `DGR plant name` (e.g. 'BARH  STPS', leading/trailing spaces) while the
    extractor stores names with collapsed/stripped whitespace. Matching on a
    normalized key recovers those plants (worth ~1.5-2% of recent India coal,
    growing over time as plants like BARH STPS / NTPL TUTICORIN ramp up).
    """
    return _re_npp.sub(r"\s+", " ", str(name)).strip().lower()


def _parse_gem_coal_type(fuel_value) -> str | None:
    """Parse GEM `Fuel` field for a coal-only plant → coal_type token.

    GEM's `Fuel` is a comma-separated list like "coal: bituminous" or
    "natural gas, industrial by-product: blast furnace gas". We only return
    a coal_type when the *first* token is a coal entry — multi-fuel plants
    and non-coal plants return None.

    Returns lowercase coal_type ("bituminous", "lignite", ...) or None.
    """
    if not isinstance(fuel_value, str):
        return None
    s = fuel_value.strip().lower()
    # Only first fuel counts; multi-fuel plants return None
    first = s.split(",", 1)[0].strip()
    if not first.startswith("coal"):
        return None
    if ":" in first:
        subtype = first.split(":", 1)[1].strip()
    else:
        subtype = ""
    if not subtype or subtype == "unknown":
        return None
    if subtype == "waste coal":
        return "waste"
    return subtype


def _is_gem_coal_row(fuel_value) -> bool:
    if not isinstance(fuel_value, str):
        return False
    return fuel_value.strip().lower().startswith("coal")


def _normalize_combustion_tech(tech_value) -> str | None:
    """Normalize GEM `Technology` value to canonical forms used by the dashboard.

    Canonical: subcritical, supercritical, ultra-supercritical, CFB, IGCC.
    Returns None for unknown/missing/non-coal tech (e.g. gas turbine).
    """
    if not isinstance(tech_value, str):
        return None
    s = tech_value.strip()
    if not s or s.lower() == "unknown":
        return None
    low = s.lower().replace("-", "").replace(" ", "")
    if low == "subcritical":
        return "subcritical"
    if low == "supercritical":
        return "supercritical"
    if low in ("ultrasupercritical", "usc"):
        return "ultra-supercritical"
    if low == "cfb":
        return "CFB"
    if low == "igcc":
        return "IGCC"
    # Non-coal combustion techs (gas turbine, combined cycle, etc.) → None
    return None


def _make_engine():
    """Create SQLAlchemy engine from environment variables."""
    load_dotenv()
    url = os.environ.get("DATABASE_URL")
    if url:
        return create_engine(url, connect_args={"connect_timeout": 30})
    # Fall back to individual env vars
    ssl = os.environ.get("POSTGRES_SSLMODE", "require")
    connection_url = URL.create(
        drivername="postgresql",
        username=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        database=os.environ["POSTGRES_DB"],
        query={"sslmode": ssl} if ssl else {},
    )
    return create_engine(connection_url, connect_args={"connect_timeout": 30})


# ---------------------------------------------------------------------------
# Step 1: Pull distinct plant names
# ---------------------------------------------------------------------------
def pull_plant_names(engine, sources: list[str] | None = None) -> pd.DataFrame:
    """Pull distinct plant names from generation tables.

    Args:
        engine: SQLAlchemy engine.
        sources: If provided, only pull from these source systems.
                 If None, pull from all sources.
    """
    all_queries = {
        # MAX(fuel_type): the DGR-2 source's own fuel section per plant
        # (single-valued per plant, verified in prod), used to suppress coal
        # enrichment on known non-coal plants more reliably than the name
        # heuristic (_is_npp_likely_non_coal missed e.g. GANDHI SAGAR PSP).
        "NPP": "SELECT plant AS plant_name, MAX(fuel_type) AS npp_fuel FROM npp_generation WHERE plant IS NOT NULL GROUP BY 1",
        # mv instead of the raw table: the DISTINCT scan over 60M+ raw rows
        # takes minutes on a cold Neon cache (observed: 6m14s, TCP-timing out
        # the rebuild); the 55k-row mat view has the identical plant set
        # (verified count-equal) and is refreshed by the ETL after every load.
        # MAX(country_code): every plant_name lives in exactly one area
        # (verified: zero multi-area names), and the area pins which country's
        # reference candidates it may match.
        # RECENT COAL generation weights the per-unit capacity apportionment
        # in _divide_entsoe_site_capacity. Coal-only because the nameplate
        # being divided is COAL capacity (load_gem sums operating coal rows);
        # trailing-24-months because the nameplate is CURRENT (operating
        # units) — lifetime weights hand retired units a share of capacity
        # they no longer have and push the active units past 100% CF.
        "ENTSOE": "SELECT plant_name, MAX(country_code) AS entsoe_area, COALESCE(SUM(generation_mwh) FILTER (WHERE fuel_type IN ('Fossil Hard coal','Fossil Brown coal/Lignite') AND month >= CURRENT_DATE - INTERVAL '24 months'), 0) AS entsoe_gen_mwh FROM mv_entsoe_plant_monthly WHERE plant_name IS NOT NULL GROUP BY 1",
        # eia_state: the state(s) EIA reports for the plant, for the GEM-ID
        # tier's state cross-check ('TX', or 'TX|OK' if EIA ever disagrees).
        "EIA": "SELECT plant_code AS plant_name, string_agg(DISTINCT state, '|' ORDER BY state) AS eia_state FROM eia_generation_data WHERE plant_code IS NOT NULL GROUP BY 1",
        # ons_untracked_fuel: the plant only ever reports fuels no GEM tracker
        # in gem_locations covers (hydro, wind, solar, nuclear) — feeds the
        # non-coal veto (a hydro dam fuzzing onto a namesake bagasse plant).
        # mv instead of the raw table, as for ENTSOE: with ONS all fuels
        # loaded (24M rows on staging) the raw scan ran past the 120s
        # statement timeout; the mat view groups by plant and fuel, so it
        # gives the same plants and flags (verified on staging: 820 = 820,
        # 0 differences). The weekly refresh-views job refreshes it;
        # rebuild-crosswalk waits for that job but does not require it to
        # succeed, so after a failed refresh a plant new that week is added
        # one week later (as for ENTSOE). Manual runs: refresh the view first.
        "ONS": "SELECT plant AS plant_name, bool_and(fuel_type IN ('Hidráulica', 'Eólica', 'Fotovoltaica', 'Nuclear')) AS ons_untracked_fuel FROM mv_ons_plant_monthly WHERE plant IS NOT NULL GROUP BY 1",
        "OE": "SELECT DISTINCT facility_name AS plant_name, latitude, longitude FROM oe_facility_generation_data WHERE facility_name IS NOT NULL",
        # occto_has_coal: whether the plant ever reports coal — feeds the
        # non-coal veto (a gas unit fuzzing onto a coal site's alias).
        "OCCTO": "SELECT plant AS plant_name, bool_or(fuel_type = 'coal') AS occto_has_coal FROM occto_generation_data WHERE plant IS NOT NULL GROUP BY 1",
        "CHILE": "SELECT DISTINCT plant AS plant_name FROM chile_generation_data WHERE plant IS NOT NULL",
    }

    queries = {k: v for k, v in all_queries.items() if sources is None or k in sources}

    frames = []
    with engine.connect() as conn:
        conn.execute(text("SET LOCAL statement_timeout = '120s'"))
        if "CHILE" in queries and conn.execute(
            text("SELECT to_regclass('chile_generation_all_fuels') IS NOT NULL")
        ).scalar():
            # ETL migration 019: Chile's units by their own fuel label. Its coal
            # plants include some the coal table never had (TER MEJILLONES,
            # TER TOCOPILLA, TER TARAPACA, TER BOCAMINA); plants without a coal
            # unit (TER PETROPOWER, petcoke) stay out.
            queries["CHILE"] += (
                " UNION SELECT DISTINCT plant FROM chile_generation_all_fuels"
                " WHERE fuel_type = 'Carbón' AND plant IS NOT NULL"
            )
        for source, sql in queries.items():
            logger.info(f"Pulling {source} plant names...")
            df = pd.read_sql(text(sql), conn)
            df["source_system"] = source
            frames.append(df)
            logger.info(f"  {source}: {len(df):,} distinct plants")

    # EIA: resolve plant_code → plant_name via lookup CSV
    eia_indices = [i for i, (src, _) in enumerate(queries.items()) if src == "EIA"]
    if eia_indices:
        eia_idx = eia_indices[0]
        eia_df = frames[eia_idx]
        if not EIA_LOOKUP_CSV.exists():
            raise FileNotFoundError(
                f"EIA plant lookup not found: {EIA_LOOKUP_CSV}\n"
                "  This file is required to map plant_code → plant_name for EIA "
                "records. Without it, the crosswalk would contain plant codes "
                "(e.g. '12345') in place of human-readable names "
                "(e.g. 'Smith Power Plant'), corrupting downstream matching.\n"
                "  Generate the lookup, or re-run with `--sources NPP ENTSOE ONS "
                "OE OCCTO` to skip EIA."
            )
        lookup = pd.read_csv(EIA_LOOKUP_CSV, dtype={"plant_code": str})
        eia_df = eia_df.rename(columns={"plant_name": "plant_code"})
        eia_df["plant_code"] = eia_df["plant_code"].astype(str)
        eia_df = eia_df.merge(lookup, on="plant_code", how="left")
        eia_df["plant_name"] = eia_df["plant_name"].fillna(eia_df["plant_code"])
        logger.info(
            f"  EIA: resolved {eia_df['plant_name'].ne(eia_df['plant_code']).sum():,} plant codes to names via lookup"
        )
        frames[eia_idx] = eia_df

    # Add plant_code=None for non-EIA sources
    for i, f in enumerate(frames):
        if "plant_code" not in f.columns:
            f["plant_code"] = None
            frames[i] = f

    out = pd.concat(frames, ignore_index=True)

    # Resolve ENTSO-E areas to reference-DB country labels. Fail loud on an
    # unknown area: a new TSO zone must be added to ENTSOE_AREA_COUNTRIES,
    # never silently matched against the whole of Europe.
    if "entsoe_area" in out.columns:
        entsoe_mask = out["source_system"] == "ENTSOE"
        areas = out.loc[entsoe_mask, "entsoe_area"]
        unknown = sorted(set(areas.dropna()) - set(ENTSOE_AREA_COUNTRIES))
        if unknown or areas.isna().any():
            raise ValueError(
                f"ENTSO-E area codes without a country mapping: {unknown or 'NULL'} "
                "— add them to ENTSOE_AREA_COUNTRIES"
            )
        out.loc[entsoe_mask, "ref_gem_country"] = areas.map(
            lambda a: ENTSOE_AREA_COUNTRIES[a]["gem"]
        )
        out.loc[entsoe_mask, "ref_gppd_country"] = areas.map(
            lambda a: ENTSOE_AREA_COUNTRIES[a]["gppd"]
        )
    return out


# ---------------------------------------------------------------------------
# Step 2: Load reference databases
# ---------------------------------------------------------------------------
def load_gem(
    source_system: str | None = None, gem_country: str | None = None
) -> dict[str, dict]:
    """GEM reference names for one source / country: {name or alias: info}.

    Read from the gem_locations / gem_units tables (GEM's API, via
    scripts/fetch_gem.py) — no spreadsheet. ``info`` carries lat/lon, the
    canonical name, gem_location_id, and for coal sites coal_type,
    combustion_tech and capacity_mw (OPERATING coal units only: summing
    cancelled and retired units once read Germany+Poland at ~145 GW where ~56
    GW operates). A location's alternative and local-language names are extra
    keys pointing at the same info, so the fuzzy stage sees aliases.

    ``gem_country`` narrows to a single country and takes precedence over the
    source's configured country list — used per ENTSO-E area so a unit's
    candidates come only from its own country.
    """
    if gem_country:
        return gemref.name_index(country=gem_country)
    if source_system and source_system in SOURCE_COUNTRIES:
        cfg = SOURCE_COUNTRIES[source_system]
        if cfg.get("gem_countries"):
            return gemref.name_index(countries=cfg["gem_countries"])
        if cfg.get("gem"):
            return gemref.name_index(country=cfg["gem"])
    return gemref.name_index()


def load_gppd(country_codes: list[str] | None = None) -> pd.DataFrame:
    """Load GPPD entries from local CSV, optionally filtered by country.

    Carries capacity_mw + primary_fuel: GPPD-matched plants used to get NULL
    capacity, which silently dropped whole fleets (Boxberg, Lippendorf,
    Jänschwalde — 52% of German generation) from capacity-factor denominators.
    """
    cols = ["name", "latitude", "longitude", "country", "capacity_mw", "primary_fuel"]
    if not GPPD_CSV.exists():
        logger.warning(f"GPPD CSV not found: {GPPD_CSV}")
        return pd.DataFrame(columns=cols)

    gppd = pd.read_csv(GPPD_CSV, usecols=cols, low_memory=False)
    if country_codes:
        gppd = gppd[gppd["country"].isin(country_codes)]
    return gppd


# ---------------------------------------------------------------------------
# Step 3: Direct matching (OE embedded coordinates)
# ---------------------------------------------------------------------------
def match_npp_via_gipt(plants_df: pd.DataFrame) -> pd.DataFrame:
    """Authoritative NPP plant matching via the manually-curated NPP_GIPT crosswalk.

    Each row in the crosswalk maps an NPP plant-unit to a GEM unit/phase ID.
    For coal plants we look up each unit in GEM, sum unit-level capacities to
    get plant-level capacity_mw, and pull lat/lon + coal_type + combustion_tech
    from GEM. State and Sector come from the crosswalk itself.

    Only `Type == "coal"` rows produce coal-metadata; non-coal NPP plants in
    the crosswalk are skipped so they fall through to fuzzy/LLM matching for
    coordinates only.
    """
    if not NPP_GIPT_CSV.exists():
        logger.warning(f"NPP_GIPT crosswalk not found: {NPP_GIPT_CSV}")
        return pd.DataFrame(columns=OUTPUT_COLUMNS)

    npp_plants = plants_df[plants_df["source_system"] == "NPP"]
    if npp_plants.empty:
        return pd.DataFrame(columns=OUTPUT_COLUMNS)

    logger.info(
        f"NPP-GIPT authoritative matching for {len(npp_plants):,} NPP plants..."
    )

    gipt = pd.read_csv(NPP_GIPT_CSV)
    gipt_coal = gipt[gipt["Type"].astype(str).str.lower() == "coal"].copy()
    logger.info(
        f"  GIPT crosswalk: {len(gipt_coal):,} coal unit rows across "
        f"{gipt_coal['DGR plant name'].nunique():,} distinct DGR plants"
    )

    results = []
    npp_names = set(npp_plants["plant_name"].dropna().astype(str).unique())
    # Map normalized key -> actual name as stored in npp_generation, so coal
    # classification survives whitespace/case differences in the crosswalk and
    # the stored `plant_name` still equals the value the dashboard joins on.
    # Build from a sorted list so a (rare) normalization collision resolves
    # deterministically rather than by set-iteration order.
    npp_by_norm = {_norm_npp_name(n): n for n in sorted(npp_names)}

    for dgr_name, group in gipt_coal.groupby("DGR plant name"):
        matched_npp_name = npp_by_norm.get(_norm_npp_name(dgr_name))
        if matched_npp_name is None:
            continue

        unit_caps = []
        coal_types = []
        techs = []
        lats, lons = [], []
        gem_project_names = []
        loc_ids: list[str] = []
        unit_ids: list[str] = []
        for _, row in group.iterrows():
            uid = row.get("GEM unit/phase ID")
            if not isinstance(uid, str):
                continue
            gu = gemref.unit(uid)
            if gu is None:
                continue
            unit_ids.append(uid)
            if gu["gem_location_id"] and gu["gem_location_id"] not in loc_ids:
                loc_ids.append(gu["gem_location_id"])
            if gu["capacity_mw"] is not None:
                unit_caps.append(
                    gu["capacity_mw"]
                )  # every unit the curated file names, as before
            if gu["coal_type"]:
                coal_types.append(gu["coal_type"])
            if gu["combustion_tech"]:
                techs.append(gu["combustion_tech"])
            if pd.notna(gu["lat"]) and pd.notna(gu["lon"]):
                lats.append(float(gu["lat"]))
                lons.append(float(gu["lon"]))
            if isinstance(gu["name"], str):
                gem_project_names.append(gu["name"])

        # Use first valid coords; sum unit capacities; first coal_type / tech as representative.
        plant_cap = sum(unit_caps) if unit_caps else None
        plant_lat = lats[0] if lats else None
        plant_lon = lons[0] if lons else None
        # These plants are authoritatively coal (GIPT Type == "coal"); GEM often
        # lacks a sub-type ("coal" with no qualifier, multi-fuel, or "unknown"),
        # which would leave coal_type NULL and make the dashboard — which keys
        # coal classification off coal_type IS NOT NULL — drop them. Default to
        # "unknown" (a value the dashboard already handles) so every coal plant
        # is classified as coal.
        plant_coal = coal_types[0] if coal_types else "unknown"
        plant_tech = techs[0] if techs else None
        plant_state = (
            group["State"].dropna().iloc[0] if group["State"].notna().any() else None
        )
        plant_sector = (
            group["Sector"].dropna().iloc[0] if group["Sector"].notna().any() else None
        )
        ref_name = gem_project_names[0] if gem_project_names else None

        if plant_lat is None or plant_lon is None:
            # Authoritative crosswalk match but GEM has no coordinates — skip;
            # rapidfuzz/LLM may still find a different reference.
            continue

        results.append(
            {
                "plant_name": matched_npp_name,
                "plant_code": None,
                "source_system": "NPP",
                "latitude": plant_lat,
                "longitude": plant_lon,
                "ref_source": "GEM",
                "matching_method": "direct",
                "confidence": "high",
                "ref_matched_name": ref_name,
                "coal_type": plant_coal,
                "combustion_tech": plant_tech,
                "capacity_mw": plant_cap,
                "state": plant_state,
                "sector": plant_sector,
                # One GEM location per plant; a unit id only when the file
                # names exactly one unit (multi-unit plants link at location
                # level like everything else).
                "gem_location_id": loc_ids[0] if len(loc_ids) == 1 else None,
                "gem_unit_id": unit_ids[0] if len(unit_ids) == 1 else None,
            }
        )

    out = (
        pd.DataFrame(results, columns=OUTPUT_COLUMNS)
        if results
        else pd.DataFrame(columns=OUTPUT_COLUMNS)
    )
    # Distinct crosswalk `DGR plant name` entries can collapse to the same NPP
    # plant under normalization (e.g. ' OPG...' vs 'OPG...'). Keep one row per
    # plant_name so the dashboard's plant-level LEFT JOIN doesn't double-count.
    if not out.empty:
        out = out.drop_duplicates(subset=["plant_name"], keep="first").reset_index(
            drop=True
        )
    logger.info(
        f"  NPP-GIPT direct: {len(out):,} matched (with capacity, state, sector)"
    )
    return out


def match_direct(plants_df: pd.DataFrame) -> pd.DataFrame:
    """Direct matching for OE plants that already have embedded coordinates."""
    results = []

    oe_plants = plants_df[plants_df["source_system"] == "OE"].copy()
    if not oe_plants.empty:
        logger.info("OE direct coordinate matching...")
        for _, row in oe_plants.iterrows():
            lat, lon = row.get("latitude"), row.get("longitude")
            if pd.notna(lat) and pd.notna(lon) and validate_coordinates(lat, lon):
                results.append(
                    {
                        "plant_name": row["plant_name"],
                        "plant_code": row.get("plant_code"),
                        "source_system": "OE",
                        "latitude": lat,
                        "longitude": lon,
                        "ref_source": "OE-direct",
                        "matching_method": "direct",
                        "confidence": None,
                        "ref_matched_name": row["plant_name"],
                    }
                )
        logger.info(f"  OE direct: {len(results):,} matched")

    return (
        pd.DataFrame(results, columns=OUTPUT_COLUMNS)
        if results
        else pd.DataFrame(columns=OUTPUT_COLUMNS)
    )


# ---------------------------------------------------------------------------
# Step 4: Rapidfuzz matching
# ---------------------------------------------------------------------------
def match_rapidfuzz(
    unmatched: pd.DataFrame,
    ref_sources: list[str] | None = None,
) -> pd.DataFrame:
    """Rapidfuzz matching against GEM and/or GPPD.

    Args:
        unmatched: DataFrame of plants to match.
        ref_sources: Which reference DBs to check (e.g. ["GEM"], ["GPPD"],
                     or None for both). Default None = both.
    """
    results = []

    for source, label, src_plants, gem_country, gppd_countries in _iter_match_groups(
        unmatched
    ):
        logger.info(f"Rapidfuzz matching {len(src_plants):,} {label} plants...")

        # Load per-group references (per-country for ENTSO-E)
        gem_names = load_gem(source, gem_country=gem_country)
        gem_norm = build_norm_index(
            gem_names, normalize_for_comparison, f"GEM[{label}]"
        )
        gem_norm_list = list(gem_norm.keys())

        gppd_df = load_gppd(gppd_countries)
        gppd_raw_names = gppd_df["name"].dropna().unique().tolist()
        gppd_norm = build_norm_index(
            gppd_raw_names, normalize_gppd_name, f"GPPD[{label}]"
        )
        gppd_norm_list = list(gppd_norm.keys())
        # Build gppd name -> coords (+ nameplate capacity for coal-primary
        # plants — see load_gppd docstring)
        gppd_coords: dict[str, dict] = {}
        for _, grow in gppd_df.iterrows():
            n = grow["name"]
            if pd.notna(n) and n not in gppd_coords:
                gppd_coords[n] = {
                    "lat": grow["latitude"],
                    "lon": grow["longitude"],
                    "capacity_mw": float(grow["capacity_mw"])
                    if pd.notna(grow.get("capacity_mw"))
                    and str(grow.get("primary_fuel")).strip() == "Coal"
                    else None,
                }

        count = 0
        for _, row in src_plants.iterrows():
            plant_name = row["plant_name"]
            if pd.isna(plant_name) or not str(plant_name).strip():
                continue

            norm_name = normalize_for_comparison(plant_name)
            if not norm_name:
                # Names that normalize to empty (e.g. "POWER PLANT (Liq.)")
                # must not be fuzzy-matched — empty-vs-anything is garbage.
                continue
            matched = False

            # --- GEM: token_sort_ratio ---
            if gem_norm_list and (ref_sources is None or "GEM" in ref_sources):
                gem_hit = process.extractOne(
                    norm_name,
                    gem_norm_list,
                    scorer=fuzz.token_sort_ratio,
                    score_cutoff=GEM_THRESHOLD,
                )
                # validate_match guards only the marginal score band: the
                # threshold-80 false positives the code documents ("BHADRA
                # HPS" → "Bhandara power station") score in the 80s, while
                # true transliteration variants score ≥ VALIDATE_TRUST_SCORE
                # and pass unguarded. Rejected hits fall through to the LLM
                # stage, which is much better at telling such pairs apart.
                if (
                    gem_hit
                    and gem_hit[1] < VALIDATE_TRUST_SCORE
                    and not validate_match(plant_name, gem_norm[gem_hit[0]])
                ):
                    logger.debug(
                        f"{source}: marginal fuzzy GEM hit (score {gem_hit[1]:.0f}) "
                        f"rejected by validate_match: "
                        f"{plant_name!r} → {gem_norm[gem_hit[0]]!r}"
                    )
                    gem_hit = None
                if gem_hit:
                    orig = gem_norm[gem_hit[0]]
                    info = gem_names[orig]
                    if validate_coordinates(info["lat"], info["lon"]):
                        results.append(
                            {
                                "plant_name": plant_name,
                                "plant_code": row.get("plant_code"),
                                "source_system": source,
                                "latitude": info["lat"],
                                "longitude": info["lon"],
                                "ref_source": "GEM",
                                "matching_method": "rapidfuzz",
                                "confidence": None,
                                "ref_matched_name": orig,
                                "gem_location_id": info.get("gem_location_id"),
                                # Suppress coal-metadata attribution when an NPP plant's
                                # name has a non-coal technology suffix (HPS/CCPP/etc.).
                                # This avoids spurious "coal" capacity on hydro/gas
                                # plants that fuzzy-matched to a similarly-named coal plant.
                                "coal_type": None
                                if (
                                    source == "NPP"
                                    and _npp_suppress_coal_metadata(
                                        plant_name, row.get("npp_fuel")
                                    )
                                )
                                else info.get("coal_type"),
                                "combustion_tech": None
                                if (
                                    source == "NPP"
                                    and _npp_suppress_coal_metadata(
                                        plant_name, row.get("npp_fuel")
                                    )
                                )
                                else info.get("combustion_tech"),
                                "capacity_mw": None
                                if (
                                    source == "NPP"
                                    and _npp_suppress_coal_metadata(
                                        plant_name, row.get("npp_fuel")
                                    )
                                )
                                else info.get("capacity_mw"),
                            }
                        )
                        matched = True
                        count += 1

            # --- GPPD: token_sort_ratio ---
            if (
                not matched
                and gppd_norm_list
                and (ref_sources is None or "GPPD" in ref_sources)
            ):
                gppd_query = normalize_gppd_name(plant_name)
                gppd_hit = (
                    process.extractOne(
                        gppd_query,
                        gppd_norm_list,
                        scorer=fuzz.token_sort_ratio,
                        score_cutoff=GPPD_THRESHOLD,
                    )
                    if gppd_query
                    else None
                )
                if (
                    gppd_hit
                    and gppd_hit[1] < VALIDATE_TRUST_SCORE
                    and not validate_match(plant_name, gppd_norm[gppd_hit[0]])
                ):
                    logger.debug(
                        f"{source}: marginal fuzzy GPPD hit (score {gppd_hit[1]:.0f}) "
                        f"rejected by validate_match: "
                        f"{plant_name!r} → {gppd_norm[gppd_hit[0]]!r}"
                    )
                    gppd_hit = None
                if gppd_hit:
                    orig = gppd_norm[gppd_hit[0]]
                    coords = gppd_coords.get(orig, {})
                    if validate_coordinates(coords.get("lat"), coords.get("lon")):
                        results.append(
                            {
                                "plant_name": plant_name,
                                "plant_code": row.get("plant_code"),
                                "source_system": source,
                                "latitude": coords["lat"],
                                "longitude": coords["lon"],
                                "ref_source": "GPPD",
                                "matching_method": "rapidfuzz",
                                "confidence": None,
                                "ref_matched_name": orig,
                                "capacity_mw": None
                                if (
                                    source == "NPP"
                                    and _npp_suppress_coal_metadata(
                                        plant_name, row.get("npp_fuel")
                                    )
                                )
                                else coords.get("capacity_mw"),
                            }
                        )
                        matched = True
                        count += 1

        logger.info(f"  {label} rapidfuzz: {count:,} matched")

    return (
        pd.DataFrame(results, columns=OUTPUT_COLUMNS)
        if results
        else pd.DataFrame(columns=OUTPUT_COLUMNS)
    )


# ---------------------------------------------------------------------------
# Step 5: LLM matching
# ---------------------------------------------------------------------------
def match_llm(
    unmatched: pd.DataFrame,
) -> pd.DataFrame:
    """LLM matching for remaining unmatched plants using GeminiNameMatcher."""
    api_key = os.environ.get("GEMINI_API_KEY", "")
    if not api_key:
        logger.warning("GEMINI_API_KEY not set — skipping LLM matching")
        return pd.DataFrame(columns=OUTPUT_COLUMNS)

    matcher = GeminiNameMatcher(api_key=api_key)
    logger.info(f"Initialized {matcher.name} matcher (model: {matcher.model})")

    results = []

    for source, label, src_plants, gem_country, gppd_countries in _iter_match_groups(
        unmatched
    ):
        logger.info(f"LLM matching {len(src_plants):,} {label} plants...")

        # Build reference lists for candidate retrieval (per-country for
        # ENTSO-E — the LLM can only pick from its own country's plants)
        gem_names = load_gem(source, gem_country=gem_country)
        gem_name_list = list(gem_names.keys())

        gppd_df = load_gppd(gppd_countries)
        gppd_raw_names = gppd_df["name"].dropna().unique().tolist()
        gppd_coords: dict[str, dict] = {}
        for _, grow in gppd_df.iterrows():
            n = grow["name"]
            if pd.notna(n) and n not in gppd_coords:
                gppd_coords[n] = {
                    "lat": grow["latitude"],
                    "lon": grow["longitude"],
                    "capacity_mw": float(grow["capacity_mw"])
                    if pd.notna(grow.get("capacity_mw"))
                    and str(grow.get("primary_fuel")).strip() == "Coal"
                    else None,
                }

        # Build retriever
        retriever_sources: dict[str, list[str]] = {"GEM": gem_name_list}
        if gppd_raw_names:
            retriever_sources["GPPD"] = gppd_raw_names
        retriever = CandidateRetriever(retriever_sources)

        # For cross-language sources (e.g., OCCTO: Japanese kanji vs English),
        # bypass fuzzy retrieval and give the LLM all candidates at once.
        if source == "OCCTO":
            all_candidates_str = retriever.get_all_candidates()

        # All reference coords for resolving LLM matches
        all_coords: dict[str, dict[str, dict]] = {
            "GEM": {
                n: {
                    "lat": info["lat"],
                    "lon": info["lon"],
                    "coal_type": info.get("coal_type"),
                    "combustion_tech": info.get("combustion_tech"),
                    "capacity_mw": info.get("capacity_mw"),
                }
                for n, info in gem_names.items()
            },
            "GPPD": gppd_coords,
        }

        for i, (_, row) in enumerate(src_plants.iterrows()):
            plant_name = row["plant_name"]
            if (i + 1) % 25 == 0:
                logger.info(f"  {label} LLM: {i + 1}/{len(src_plants)}")

            if source == "OCCTO":
                candidates_str = all_candidates_str
            else:
                candidates_str = retriever.get_candidates(plant_name, limit=15)
            result = matcher.match(plant_name, candidates_str, source_system=source)

            confidence = _normalize_confidence(result.confidence)
            # Surface a malformed-LLM-response (non-string match) from a paid
            # batch rather than dropping it silently like the neighbouring
            # failure paths log their discards.
            if result.match is not None and not isinstance(result.match, str):
                logger.warning(
                    f"{source}: LLM returned non-string match for "
                    f"{plant_name!r}: {result.match!r} — treating as no-match"
                )
            if _usable_llm_match(result.match, confidence):
                # The "SOURCE: " prefix in the match text is authoritative —
                # the model's separate `source` field sometimes answers
                # "Crosswalk" (an option the prompt offers but all_coords
                # doesn't carry) or varies in case, which used to drop
                # structurally valid matches with no log.
                prefix_source, matched_name = _clean_llm_match(result.match)
                ref_source = prefix_source or result.source

                # Look up coordinates
                coords = all_coords.get(ref_source, {}).get(matched_name, {})
                if not coords:
                    # Last resort: search the other reference sets by name —
                    # but only accept an UNAMBIGUOUS hit. The same plant name
                    # can exist in both GEM and GPPD with different
                    # coordinates; guessing (first source wins) would be a
                    # silent wrong-coordinate path.
                    holders = [
                        (cand_source, cand_coords[matched_name])
                        for cand_source, cand_coords in all_coords.items()
                        if matched_name in cand_coords
                    ]
                    if len(holders) == 1:
                        ref_source, coords = holders[0]
                    elif len(holders) > 1:
                        logger.warning(
                            f"{source}: LLM match {matched_name!r} for "
                            f"{plant_name!r} is ambiguous across "
                            f"{[s for s, _ in holders]} — discarded"
                        )
                lat, lon = coords.get("lat"), coords.get("lon")

                coords_ok = validate_coordinates(lat, lon)
                if not coords_ok:
                    logger.warning(
                        f"{source}: LLM match for {plant_name!r} DISCARDED — "
                        f"could not resolve {ref_source!r}/{matched_name!r} to "
                        f"valid coordinates (llm source field: {result.source!r})"
                    )
                if coords_ok:
                    results.append(
                        {
                            "plant_name": plant_name,
                            "plant_code": row.get("plant_code"),
                            "source_system": source,
                            "latitude": lat,
                            "longitude": lon,
                            "ref_source": ref_source or "LLM",
                            "matching_method": "llm",
                            "confidence": confidence,
                            "ref_matched_name": matched_name,
                            "reasoning": result.reasoning,
                            "gem_location_id": coords.get("gem_location_id"),
                            # Same NPP non-coal suppression as the rapidfuzz path.
                            "coal_type": None
                            if (
                                source == "NPP"
                                and _npp_suppress_coal_metadata(
                                    plant_name, row.get("npp_fuel")
                                )
                            )
                            else coords.get("coal_type"),
                            "combustion_tech": None
                            if (
                                source == "NPP"
                                and _npp_suppress_coal_metadata(
                                    plant_name, row.get("npp_fuel")
                                )
                            )
                            else coords.get("combustion_tech"),
                            "capacity_mw": None
                            if (
                                source == "NPP"
                                and _npp_suppress_coal_metadata(
                                    plant_name, row.get("npp_fuel")
                                )
                            )
                            else coords.get("capacity_mw"),
                        }
                    )

        logger.info(
            f"  {source} LLM: {len([r for r in results if r['source_system'] == source]):,} matched"
        )

    return (
        pd.DataFrame(results, columns=OUTPUT_COLUMNS)
        if results
        else pd.DataFrame(columns=OUTPUT_COLUMNS)
    )


def _log_per_source(matched_df: pd.DataFrame, input_df: pd.DataFrame, stage: str):
    """Log per-source breakdown for a matching stage."""
    for src in input_df["source_system"].unique():
        src_total = len(input_df[input_df["source_system"] == src])
        src_matched = (
            len(matched_df[matched_df["source_system"] == src])
            if not matched_df.empty
            else 0
        )
        pct = src_matched / src_total if src_total > 0 else 0
        logger.info(f"    {src:8s}: {src_matched:,}/{src_total:,} ({pct:.1%})")


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------
def _divide_entsoe_site_capacity(
    rows: pd.DataFrame, gen_by_plant: dict[str, float] | None = None
) -> pd.DataFrame:
    """Apportion reference plant capacity across ENTSO-E units matched to it.

    ENTSO-E publishes per UNIT while both references are plant-level, so a
    site's nameplate used to be stamped whole onto EVERY unit (Neurath A–G
    each 4,424 MW — the entire complex), inflating fleet capacity ~3x and
    gutting capacity factors.

    PRECONDITION: every row to be divided still carries the reference's
    SITE-LEVEL capacity, as freshly stamped by the matching stages — the
    division is row_capacity × weight, so applying it to already-divided rows
    divides them twice. Rows with a ``capacity_source`` (frozen legacy shares,
    HJKS) are never re-divided.

    Apportionment is by each unit's share of the site's observed generation
    (``gen_by_plant``: plant_name → recent coal MWh). Equal division looked
    simpler but gives RETIRED units the same share as active ones, pushing
    the active units past 100% CF (Neurath A–E retired; F/G at 4,424/7 MW
    each read ~117%) — and the dashboard excludes >100%-CF plants from fleet
    CF, silently dropping exactly the hottest units (14.7% of EU generation).
    Generation-share weighting makes every unit's CF equal its site's CF,
    which is the honest statement of what we actually know. Sites with no
    generation info fall back to equal division. Per-site and fleet sums
    equal the reference nameplate either way.

    Mixed sites: where some units of a site are frozen (legacy shares from the
    cutover) and others are freshly matched, the fresh units share only the
    capacity the frozen ones do not already hold (site − Σ frozen, floor 0),
    so a site never sums to more than its nameplate.
    """
    if "capacity_source" not in rows.columns:
        rows["capacity_source"] = None
    entsoe = (rows["source_system"] == "ENTSOE") & rows["ref_matched_name"].notna()
    if "gem_location_id" in rows.columns:
        by_name = (
            rows["ref_source"].astype(str) + "|" + rows["ref_matched_name"].astype(str)
        )
        site_key_all = rows["gem_location_id"].where(
            rows["gem_location_id"].notna(), by_name
        )
    else:
        site_key_all = (
            rows["ref_source"].astype(str) + "|" + rows["ref_matched_name"].astype(str)
        )
    frozen = entsoe & rows["capacity_source"].notna() & rows["capacity_mw"].notna()
    fresh = entsoe & rows["capacity_source"].isna() & rows["capacity_mw"].notna()
    if not fresh.any():
        return rows

    frozen_by_site = rows.loc[frozen, "capacity_mw"].groupby(site_key_all[frozen]).sum()
    sub = rows.loc[fresh].copy()
    site_key = site_key_all[fresh]
    gen = sub["plant_name"].map(gen_by_plant or {}).fillna(0.0)
    site_gen = gen.groupby(site_key).transform("sum")
    unit_counts = sub.groupby(site_key)["plant_name"].transform("count")
    # Generation share where the site has any observed generation, else equal.
    weights = (gen / site_gen).where(site_gen > 0, 1.0 / unit_counts)
    remaining = (sub["capacity_mw"] - site_key.map(frozen_by_site).fillna(0.0)).clip(
        lower=0.0
    )
    rows.loc[fresh, "capacity_mw"] = remaining * weights
    rows.loc[fresh, "capacity_source"] = "ENTSOE_APPORTIONED"
    n_shared = int((unit_counts > 1).sum())
    n_equal_fallback = int(((site_gen <= 0) & (unit_counts > 1)).sum())
    n_mixed = int(site_key.isin(frozen_by_site.index).sum())
    logger.info(
        f"ENTSO-E unit capacity: apportioned site nameplate by generation share "
        f"for {n_shared:,} of {int(fresh.sum()):,} capacity-bearing unit rows "
        f"({n_equal_fallback:,} fell back to equal division; {n_mixed:,} shared a site with frozen rows)"
    )
    return rows


def load_hjks_coal_units(csv_path: "Path | None" = None) -> pd.DataFrame:
    """Active COAL units from the HJKS list: code, plant, unit, rated MW.

    Coal-only (発電形式 contains 石炭): the crosswalk's capacity_mw means
    OPERATING COAL capacity everywhere, and the dashboard's Japan queries
    filter occto rows to fuel_type='coal' — an all-fuel sum handed a
    coal-only numerator an inflated denominator (富山新港: 250 MW of coal
    units read against 1,665 MW of oil+gas+coal registrations).

    A unit's rated output is 認可出力（変更後） when a modification is
    recorded, else 認可出力 (both kW). Units whose 稼働終了日 has passed
    are excluded (9999/12/31 marks no planned end; the current HJKS list
    carries no already-ended units — the filter is belt-and-braces).
    Unparsable rated outputs are dropped LOUDLY: the apply step requires
    every referenced code to resolve, so a dropped unit surfaces there.
    """
    path = csv_path or HJKS_CSV
    if not path.exists():
        raise FileNotFoundError(
            f"HJKS unit list not found: {path} — run "
            "scripts/fetch_hjks_units.py (a build without it would silently "
            "revert OCCTO capacities to GEM's coal-slice values)"
        )
    # index_col=False: rows end with a trailing comma (13 fields vs 12
    # headers); without it pandas promotes the first column to the index and
    # shifts every value one column left.
    df = pd.read_csv(path, index_col=False, dtype={"発電所コード": str})
    df = df[df["発電形式"].astype(str).str.contains("石炭")]

    ended = pd.to_datetime(df["稼働終了日"], format="%Y/%m/%d", errors="coerce")
    active = ended.isna() | (ended >= pd.Timestamp.now())

    modified = pd.to_numeric(df["認可出力（変更後）"], errors="coerce")
    original = pd.to_numeric(df["認可出力"], errors="coerce")
    rated_kw = modified.fillna(original)
    n_unparsable = int((rated_kw.isna() & active).sum())
    if n_unparsable:
        logger.warning(
            f"HJKS: {n_unparsable} active coal unit(s) with unparsable "
            "認可出力 dropped — their plants will keep GEM capacity"
        )

    out = pd.DataFrame(
        {
            "code": df["発電所コード"].astype(str).str.strip(),
            "hjks_plant": df["発電所名"].astype(str).str.strip(),
            "unit": df["ユニット名"].astype(str).str.strip(),
            "mw": rated_kw / 1000.0,
        }
    )[active & rated_kw.notna()]
    return out.reset_index(drop=True)


def _apply_hjks_occto_capacity(
    rows: pd.DataFrame,
    codes_by_plant: dict[str, list[str]],
    csv_path: "Path | None" = None,
) -> pd.DataFrame:
    """Override OCCTO coal capacity with HJKS rated output, joined by code.

    OCCTO data is unit-level with a per-row fuel_type; the dashboard
    aggregates it per plant and filters to coal. GEM only knows a plant's
    coal slice as ONE number that often misses co-fired/captive units (Hofu
    Biomass read 219% CF from GEM's 36 MW vs 112 MW rated), while HJKS
    rated output is authoritative and keyed by 発電所コード — the namespace
    occto_generation_data carries. ``codes_by_plant`` must therefore hold
    the codes of the plant's COAL rows only.

    Guards, both required by review:
    - A plant is overridden only when EVERY one of its coal codes resolves
      in HJKS — a partial sum would silently overwrite GEM with a too-small
      denominator (the inverse of the bug this fixes). Misses keep GEM and
      log.
    - The same physical unit can be registered under several codes (勿来
      8号機 exists per grid area), so units are deduplicated on
      (HJKS plant name, unit name) before summing.

    Overridden rows get capacity_source='HJKS'; ref_source still describes
    where the COORDINATES came from.
    """
    hjks = load_hjks_coal_units(csv_path)
    by_code = dict(tuple(hjks.groupby("code")))

    occto = rows["source_system"] == "OCCTO"
    if "capacity_source" not in rows.columns:
        rows["capacity_source"] = None
    overridden = skipped = 0
    for idx in rows.index[occto]:
        codes = codes_by_plant.get(rows.at[idx, "plant_name"]) or []
        if not codes:
            continue
        missing = [c for c in codes if c not in by_code]
        if missing:
            skipped += 1
            logger.debug(
                f"OCCTO/HJKS: {rows.at[idx, 'plant_name']!r} keeps GEM "
                f"capacity — code(s) {missing} not in HJKS coal list"
            )
            continue
        units = pd.concat([by_code[c] for c in codes])
        units = units.drop_duplicates(subset=["hjks_plant", "unit"])
        mw = float(units["mw"].sum())
        if mw > 0:
            rows.at[idx, "capacity_mw"] = mw
            rows.at[idx, "capacity_source"] = "HJKS"
            overridden += 1
    logger.info(
        f"OCCTO capacity: HJKS coal rated output applied to {overridden:,} "
        f"plants ({skipped:,} kept GEM — codes below HJKS's disclosure "
        f"threshold; {int(occto.sum()):,} OCCTO rows total)"
    )
    return rows


def _pull_occto_plant_codes(engine) -> dict[str, list[str]]:
    """plant → distinct plant codes of its COAL rows.

    Coal-only on purpose: a multi-fuel plant's gas/oil registrations must
    not contribute codes, and pure non-coal plants must get none at all
    (58 LNG/oil plants briefly carried coal capacity_mw when this was
    unfiltered).
    """
    with engine.connect() as conn:
        conn.execute(text("SET LOCAL statement_timeout = '120s'"))
        rows = conn.execute(
            text(
                "SELECT DISTINCT plant, plant_code FROM occto_generation_data "
                "WHERE plant IS NOT NULL AND plant_code IS NOT NULL "
                "AND fuel_type = 'coal'"
            )
        ).fetchall()
    out: dict[str, list[str]] = {}
    for plant, code in rows:
        code = str(code).strip()
        if code:
            out.setdefault(plant, []).append(code)
    return out


# ---------------------------------------------------------------------------
# GEM identity: decisions, grandfathering, derivation, reviewer candidates
# ---------------------------------------------------------------------------


def _row_key(df: pd.DataFrame) -> pd.Series:
    """The crosswalk's natural key: (source_system, COALESCE(plant_code, plant_name))."""
    code = (
        df["plant_code"]
        if "plant_code" in df.columns
        else pd.Series([None] * len(df), index=df.index)
    )
    return (
        df["source_system"].astype(str)
        + "|"
        + code.where(code.notna(), df["plant_name"]).astype(str)
    )


def _stamp_source_country(rows: pd.DataFrame, plants_df: pd.DataFrame) -> pd.DataFrame:
    """GEM-named country of the SOURCE plant; the country guard compares against it."""
    # Seed from any pre-set values: CT rows arrive with source_country already
    # stamped by match_ct (per-plant, from CT_ISO3_TO_GEM_COUNTRY).
    if "source_country" in rows.columns:
        country = rows["source_country"].copy().astype(object)
    else:
        country = pd.Series([None] * len(rows), index=rows.index, dtype=object)
    for src, cfg in SOURCE_COUNTRIES.items():
        if cfg.get("gem"):
            country[rows["source_system"] == src] = cfg["gem"]
    if "ref_gem_country" in plants_df.columns:
        by_name = (
            plants_df[plants_df["source_system"] == "ENTSOE"]
            .dropna(subset=["ref_gem_country"])
            .set_index("plant_name")["ref_gem_country"]
            .to_dict()
        )
        ent = rows["source_system"] == "ENTSOE"
        country[ent] = rows.loc[ent, "plant_name"].map(by_name)
    rows["source_country"] = country
    return rows


def load_existing_decisions(engine) -> pd.DataFrame:
    """Rows of the LIVE plant_crosswalk a person (or the cutover) decided.

    Tier 0 of the funnel: these link columns are re-emitted verbatim and never
    re-matched. Returns an empty frame on a database that predates the link
    columns (first run after this change).
    """
    with engine.connect() as conn:
        cols = {
            r[0]
            for r in conn.execute(
                text(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = 'public' AND table_name = 'plant_crosswalk'"
                )
            )
        }
        if not {"decided_by", "gem_location_id"} <= cols:
            logger.info("plant_crosswalk has no decision columns yet — tier 0 empty")
            return pd.DataFrame(
                columns=["source_system", "plant_code", "plant_name", *LINK_COLUMNS]
            )
        wanted = [
            "source_system",
            "plant_code",
            "plant_name",
            *LINK_COLUMNS,
            *FROZEN_VALUE_COLUMNS,
        ]
        sel = ", ".join(c for c in wanted if c in cols)
        df = pd.read_sql(
            text(
                f"SELECT {sel} FROM plant_crosswalk WHERE decided_by IS NOT NULL OR not_in_gem"
            ),
            conn,
        )
    for c in [*LINK_COLUMNS, *FROZEN_VALUE_COLUMNS]:
        if c not in df.columns:
            df[c] = None
    logger.info(f"tier 0: {len(df):,} decided rows loaded from plant_crosswalk")
    return df


def apply_decisions(rows: pd.DataFrame, decisions: pd.DataFrame) -> pd.DataFrame:
    """Overwrite link columns with existing decisions, keyed on the natural key."""
    if decisions.empty:
        return rows
    dec = decisions.copy()
    dec["_k"] = _row_key(dec)
    dec = dec.drop_duplicates("_k").set_index("_k")
    keys = _row_key(rows)
    hit = keys.isin(dec.index)
    for col in LINK_COLUMNS:
        rows.loc[hit, col] = keys[hit].map(dec[col]).values
    # Legacy rows are frozen: their displayed values travel with the decision.
    legacy = hit & (keys.map(dec["matching_method"]) == "legacy")
    for col in FROZEN_VALUE_COLUMNS:
        if col in dec.columns:
            rows.loc[legacy, col] = keys[legacy].map(dec[col]).values
    logger.info(
        f"tier 0: {int(hit.sum()):,} rows carry a prior decision (of {len(dec):,} on file); "
        f"{int(legacy.sum()):,} legacy rows keep their frozen values"
    )
    return rows


def _same_values(new_row, live_row, compare_capacity: bool) -> bool:
    """Displayed values equal (NaN == NaN; coordinates to 1e-6, capacity to 0.5 MW)."""

    def eq(a, b, tol=None):
        if pd.isna(a) and pd.isna(b):
            return True
        if pd.isna(a) or pd.isna(b):
            return False
        return abs(float(a) - float(b)) <= tol if tol is not None else str(a) == str(b)

    checks = [
        eq(new_row["latitude"], live_row["latitude"], 1e-6),
        eq(new_row["longitude"], live_row["longitude"], 1e-6),
        eq(new_row["coal_type"], live_row["coal_type"]),
        eq(new_row["combustion_tech"], live_row["combustion_tech"]),
    ]
    if compare_capacity:
        checks.append(eq(new_row["capacity_mw"], live_row["capacity_mw"], 0.5))
    return all(checks)


GPPD_MIGRATION_KM = 1.0  # both databases agree on the site to ~a plant footprint
GPPD_MIGRATION_FUZZ = 80.0


def migrate_gppd_to_gem(rows: pd.DataFrame, live: pd.DataFrame) -> pd.DataFrame:
    """One-off purge of GPPD (2026-09-15, user decision: GEM is the ONLY reference).

    For every LIVE row that still cites GPPD, try the geography-first link the
    CT lane validated: the row's (GPPD) coordinates anchor a search for a coal
    GEM site in-country within GPPD_MIGRATION_KM, confirmed by a name fuzz
    (raw or normalized, best of plant_name and the GPPD-matched name)
    >= GPPD_MIGRATION_FUZZ. Hits become DURABLE tier-0 decisions
    (decided_by='gppd-migration-2026-09'): the GPPD anchor is gone after this
    pass, so a weekly rebuild could never re-derive these links.

    Misses: a legacy-frozen GPPD row loses its frozen values and goes back to
    open (the freeze was GPPD data under another name); fresh GPPD matches no
    longer exist because the matching stage is removed. Human-decided rows are
    never touched.
    """
    from datetime import date

    if live.empty:
        return rows
    gppd_live = live[live["ref_source"] == "GPPD"].copy()
    if gppd_live.empty:
        return rows
    gppd_live["_k"] = _row_key(gppd_live)
    gppd_live = gppd_live.drop_duplicates("_k").set_index("_k")
    keys = _row_key(rows)
    today = date.today().isoformat()
    idx_cache: dict[str, tuple[dict, list]] = {}
    n_link = n_open = n_skip_human = 0
    for idx, k in keys.items():
        if k not in gppd_live.index:
            continue
        dec = rows.at[idx, "decided_by"]
        if pd.notna(dec) and str(dec) not in ("", "legacy-pipeline"):
            n_skip_human += 1
            continue
        lv = gppd_live.loc[k]
        country = rows.at[idx, "source_country"] or lv.get("source_country")
        lat, lon = lv.get("latitude"), lv.get("longitude")
        linked = None
        if country and pd.notna(lat) and pd.notna(lon):
            if country not in idx_cache:
                idx_cache[country] = _ct_country_index(country)
            _, loc_list = idx_cache[country]
            best = None
            for loc_id, glat, glon, is_coal, names in loc_list:
                if not is_coal:
                    continue
                d = _haversine_km(float(lat), float(lon), glat, glon)
                if d < GPPD_MIGRATION_KM and (best is None or d < best[1]):
                    best = (loc_id, d, names)
            if best is not None:
                probes = [str(lv.get("plant_name") or "")]
                if isinstance(lv.get("ref_matched_name"), str):
                    probes.append(lv["ref_matched_name"])
                # token_set_ratio handles subset names ('Rawhide' vs 'Rawhide
                # Energy Station' = 100 where token_sort scores ~50). Safe as a
                # sanity veto only because the hard gates already ran: coal
                # site, same country, < 1 km of the GPPD coordinates.
                score = max(
                    max(
                        fuzz.token_sort_ratio(
                            normalize_for_comparison(q), normalize_for_comparison(nm)
                        ),
                        fuzz.token_sort_ratio(q.casefold(), str(nm).casefold()),
                        fuzz.token_set_ratio(q.casefold(), str(nm).casefold()),
                    )
                    for q in probes
                    for nm in best[2]
                )
                if score >= GPPD_MIGRATION_FUZZ:
                    linked = gemref.location(best[0])
        if linked is not None:
            rows.at[idx, "gem_location_id"] = linked["gem_location_id"]
            rows.at[idx, "ref_source"] = "GEM"
            rows.at[idx, "ref_matched_name"] = linked["name"]
            rows.at[idx, "matching_method"] = "gppd-geo"
            rows.at[idx, "confidence"] = "medium"
            rows.at[idx, "decided_by"] = "gppd-migration-2026-09"
            rows.at[idx, "decided_on"] = today
            rows.at[idx, "note"] = (
                f"GPPD purge: geo-linked at {GPPD_MIGRATION_KM} km to GEM "
                f"(was GPPD '{lv.get('ref_matched_name')}')"
            )
            rows.at[idx, "latitude"] = linked["lat"]
            rows.at[idx, "longitude"] = linked["lon"]
            rows.at[idx, "coal_type"] = linked["coal_type"]
            rows.at[idx, "combustion_tech"] = linked["combustion_tech"]
            # Capacity: GEM SITE sum; capacity_source stays NULL so the
            # ENTSO-E division apportions unit rows (a unit row keeping the
            # full site figure is the Walsum double-count bug). Non-ENTSOE
            # sources use site capacity directly, same as any GEM-ref row.
            rows.at[idx, "capacity_mw"] = linked["capacity_mw"]
            rows.at[idx, "capacity_source"] = None
            n_link += 1
        else:
            # cannot confirm a GEM identity: the row goes back to OPEN and the
            # GPPD-derived values go with it — no reference, no counterfeit
            # provenance. It stays in the review queue (with candidates).
            for col in (
                "latitude",
                "longitude",
                "ref_source",
                "ref_matched_name",
                "coal_type",
                "combustion_tech",
                "capacity_mw",
                "capacity_source",
                "gem_location_id",
                "confidence",
            ):
                rows.at[idx, col] = None
            rows.at[idx, "matching_method"] = None
            rows.at[idx, "decided_by"] = None
            rows.at[idx, "decided_on"] = None
            rows.at[idx, "note"] = "GPPD purge 2026-09: no confirmable GEM site — needs review"
            n_open += 1
    logger.info(
        f"GPPD migration: {n_link:,} geo-linked to GEM, {n_open:,} opened for review, "
        f"{n_skip_human:,} human-decided rows untouched"
    )
    return rows


def grandfather_legacy(rows: pd.DataFrame, live: pd.DataFrame) -> pd.DataFrame:
    """One-off cutover: today's matches become `legacy` decisions, values frozen.

    The dashboard must not move on cutover day. So every row of the LIVE
    crosswalk that has coordinates and that the new pipeline did not reproduce
    identically keeps its live coordinates, capacity, coal type and technology
    verbatim, marked ``matching_method = legacy`` / ``decided_by =
    legacy-pipeline`` — a decision like any other, re-emitted by every later
    rebuild (tier 0). Where the live reference name resolves to exactly one
    GEM location in the source's country, the row also gets its GEM ID; GPPD
    matches and unresolvable names get the frozen values without a link and a
    note saying why, so the review team can see them as lower-priority rows.

    Pipeline-reproduced rows (same GEM location) stay pipeline rows. Legacy
    values are refreshed from GEM only by an explicit later pass, never by a
    routine rebuild — that pass gets its own before/after diff.
    """
    from datetime import date

    if live.empty or "ref_matched_name" not in live.columns:
        return rows
    live = live[live["latitude"].notna() | live["capacity_mw"].notna()].copy()
    live["_k"] = _row_key(live)
    live = live.drop_duplicates("_k").set_index("_k")
    keys = _row_key(rows)
    today = date.today().isoformat()
    n_linked = n_diff = n_frozen_gppd = n_frozen_unres = 0
    copy_cols = [
        "latitude",
        "longitude",
        "ref_source",
        "ref_matched_name",
        "coal_type",
        "combustion_tech",
        "capacity_mw",
        "state",
        "sector",
    ]
    for idx, k in keys.items():
        if k not in live.index:
            continue
        if pd.notna(rows.at[idx, "decided_by"]):
            continue
        lv = live.loc[k]
        # Pipeline reproduced the live row — same reference AND same displayed
        # values — stays a pipeline row. Values are compared because the
        # reference itself moved (Feb-2026 CSV → API release; capacity-weighted
        # coal type); ENTSO-E capacity is excluded from the comparison since its
        # per-unit share is legitimately re-weighted on every rebuild (site
        # totals are checked by the verify gates instead).
        cmp_cap = lv["source_system"] != "ENTSOE"
        same_ref = (
            rows.at[idx, "ref_source"] == lv["ref_source"]
            and rows.at[idx, "ref_matched_name"] == lv["ref_matched_name"]
        )
        if same_ref and _same_values(rows.loc[idx], lv, cmp_cap):
            continue
        L = (
            gemref.resolve_name(lv["ref_matched_name"], rows.at[idx, "source_country"])
            if lv["ref_source"] == "GEM"
            else None
        )
        current = rows.at[idx, "gem_location_id"]
        if (
            L is not None
            and pd.notna(current)
            and current == L
            and _same_values(rows.loc[idx], lv, cmp_cap)
        ):
            continue
        # Freeze the live values.
        for c in copy_cols:
            if c in lv.index:
                rows.at[idx, c] = lv[c]
        rows.at[idx, "capacity_source"] = (
            lv["capacity_source"]
            if pd.notna(lv.get("capacity_source"))
            else ("LEGACY" if pd.notna(lv["capacity_mw"]) else None)
        )
        note = f"grandfathered {lv['matching_method']} match to {lv['ref_source']} {lv['ref_matched_name']!r}"
        if same_ref:
            note += "; pipeline reproduces the match, values frozen"
        if L is not None:
            rows.at[idx, "gem_location_id"] = L
            rows.at[idx, "gem_name_at_decision"] = gemref.location(L)["name"]
            rows.at[idx, "gem_country_at_decision"] = gemref.country_of(L)
            if pd.notna(current) and current != L:
                note += f"; pipeline proposed {current}"
                n_diff += 1
            else:
                n_linked += 1
        else:
            rows.at[idx, "gem_location_id"] = None
            if lv["ref_source"] == "GEM":
                note += "; GEM name did not resolve to one location — review"
                n_frozen_unres += 1
            else:
                note += "; no GEM link — review"
                n_frozen_gppd += 1
        rows.at[idx, "matching_method"] = "legacy"
        rows.at[idx, "decided_by"] = "legacy-pipeline"
        rows.at[idx, "decided_on"] = today
        rows.at[idx, "note"] = note
    logger.info(
        f"grandfather: {n_linked:,} live matches frozen with a GEM link, {n_diff:,} kept over a differing "
        f"pipeline proposal (noted), {n_frozen_gppd:,} GPPD matches frozen without a link, "
        f"{n_frozen_unres:,} GEM names unresolvable → frozen, flagged for review"
    )
    return rows


def derive_from_gem(
    rows: pd.DataFrame, npp_fuel_by_name: dict[str, str]
) -> pd.DataFrame:
    """Rows linked by a MANUAL decision get their attributes from GEM.

    Pipeline-matched rows already carry them from the matching stage; legacy
    rows keep their frozen live values (see grandfather_legacy). Site
    capacity is the sum of OPERATING coal units and is apportioned per ENTSO-E
    unit afterwards, so this must run before _divide_entsoe_site_capacity.
    """
    # gppd-geo rows are durable decisions too: tier 0 restores only their
    # link columns, so without re-deriving they rebuild with no coordinates
    # or capacity (the 271 GPPD-purge links).
    decided = rows["matching_method"].isin(DERIVED_METHODS) & rows[
        "gem_location_id"
    ].notna()
    n = 0
    for idx in rows.index[decided]:
        info = gemref.location(rows.at[idx, "gem_location_id"])
        if info is None:
            continue
        rows.at[idx, "latitude"] = info["lat"]
        rows.at[idx, "longitude"] = info["lon"]
        rows.at[idx, "ref_source"] = "GEM"
        rows.at[idx, "ref_matched_name"] = info["name"]
        suppress = rows.at[
            idx, "source_system"
        ] == "NPP" and _npp_suppress_coal_metadata(
            rows.at[idx, "plant_name"], npp_fuel_by_name.get(rows.at[idx, "plant_name"])
        )
        rows.at[idx, "coal_type"] = None if suppress else info["coal_type"]
        rows.at[idx, "combustion_tech"] = None if suppress else info["combustion_tech"]
        if rows.at[idx, "source_system"] != "CT":
            # CT keeps its own capacity even when a human links the row: 515
            # CT plants are co-fired (whole-plant generation vs GEM's
            # coal-only nameplate), and 414 linked sites have no operating
            # GCPT sum at all — GEM capacity would wipe or inflate CF.
            rows.at[idx, "capacity_mw"] = None if suppress else info["capacity_mw"]
        n += 1
    both = rows["not_in_gem"].astype(bool) & rows["gem_location_id"].notna()
    if both.any():
        raise ValueError(
            f"{int(both.sum())} rows are both linked and not_in_gem: {rows.loc[both, 'plant_name'].head(5).tolist()}"
        )
    logger.info(f"derived GEM attributes for {n:,} decided rows")
    return rows


def _stamp_capacity_source(rows: pd.DataFrame) -> pd.DataFrame:
    has = rows["capacity_mw"].notna() & rows["capacity_source"].isna()
    rows.loc[has & (rows["ref_source"] == "GEM"), "capacity_source"] = "GEM"
    rows.loc[has & (rows["ref_source"] == "GPPD"), "capacity_source"] = "GPPD"
    return rows


CANDIDATE_CUTOFF = 55


def add_candidates(rows: pd.DataFrame, plants_df: pd.DataFrame) -> pd.DataFrame:
    """Top-3 within-country GEM candidates for every row still without a link."""
    open_rows = rows[
        rows["gem_location_id"].isna()
        & (rows["not_in_gem"] != True)  # noqa: E712
        # CT candidates are prewritten by match_ct from its per-country index;
        # this generic path would hand CT a global (or empty) candidate pool.
        & (rows["source_system"] != "CT")
    ]
    if open_rows.empty:
        return rows
    work = open_rows[["plant_name", "source_system"]].copy()
    if "ref_gem_country" in plants_df.columns:
        by_name = plants_df[plants_df["source_system"] == "ENTSOE"].set_index(
            "plant_name"
        )
        ent = work["source_system"] == "ENTSOE"
        work.loc[ent, "ref_gem_country"] = work.loc[ent, "plant_name"].map(
            by_name["ref_gem_country"]
        )
        work.loc[ent, "ref_gppd_country"] = work.loc[ent, "plant_name"].map(
            by_name["ref_gppd_country"]
        )
    filled = 0
    for source, label, sub, gem_country, _ in _iter_match_groups(work):
        gem_names = load_gem(source, gem_country=gem_country)
        norm = build_norm_index(
            gem_names, normalize_for_comparison, f"GEM[{label}] candidates"
        )
        choices = list(norm.keys())
        if not choices:
            continue
        for idx, r in sub.iterrows():
            q = normalize_for_comparison(str(r["plant_name"]))
            if not q:
                continue
            seen: dict[str, tuple[str, float]] = {}
            for key, score, _ in process.extract(
                q,
                choices,
                scorer=fuzz.token_sort_ratio,
                limit=10,
                score_cutoff=CANDIDATE_CUTOFF,
            ):
                info = gem_names[norm[key]]
                L = info.get("gem_location_id")
                if L and (L not in seen or seen[L][1] < score):
                    seen[L] = (info["name"], float(score))
            top = sorted(seen.items(), key=lambda kv: -kv[1][1])[:3]
            for i, (L, (name, score)) in enumerate(top, 1):
                rows.at[idx, f"candidate_{i}_id"] = L
                rows.at[idx, f"candidate_{i}_name"] = name
                rows.at[idx, f"candidate_{i}_score"] = round(score, 1)
            if top:
                filled += 1
    logger.info(
        f"candidates: hints written for {filled:,} of {len(open_rows):,} unlinked rows"
    )
    return rows


# ── Climate TRACE (CT): the 8th source — a parallel lane ─────────────────────
# CT rows never enter the name-keyed generic stages (pull_plant_names,
# match_rapidfuzz, GPPD, LLM, add_candidates): Climate TRACE's coal inventory
# is itself built on GEM, so exact-name+geography links ~86% mechanically, and
# the generic machinery's (plant_name, source_system) identity would drop CT's
# 13 duplicate-name pairs. match_ct() produces fully-formed crosswalk rows that
# splice in just before the tier-0 decision re-apply.
#
# GEM supplies IDENTITY (gem_location_id, coords, coal_type, combustion_tech).
# CAPACITY STAYS CT's (capacity_source='CT'): 515 of 3,028 CT coal plants are
# co-fired and their generation_mwh is whole-plant, so GEM's coal-only
# nameplate would inflate their capacity factor 5-15x (Dolna Odra: 2,274 MW CT
# vs 464 MW GEM operating coal). Reviewed 2026-09-15 (Opus cold review, D2).

# ISO3 (CT's country_code) → GEM's country naming, which source_country and
# the xw_guard/gate6c country checks compare against. Derived from prod by
# geographic majority and verified: every value exists in gem_locations, every
# CT coal ISO3 is present. Traps that bit during derivation: GEM spells
# "Türkiye" (non-ASCII), "Czech Republic" (not Czechia), "Macao" (not Macau);
# Kosovo is XKX here but KOS in GPPD (CT never touches GPPD).
CT_ISO3_TO_GEM_COUNTRY = {
    "ARE": "United Arab Emirates",
    "ARG": "Argentina",
    "AUS": "Australia",
    "AUT": "Austria",
    "BEL": "Belgium",
    "BGD": "Bangladesh",
    "BGR": "Bulgaria",
    "BIH": "Bosnia and Herzegovina",
    "BRA": "Brazil",
    "BRN": "Brunei",
    "BWA": "Botswana",
    "CAN": "Canada",
    "CHL": "Chile",
    "CHN": "China",
    "COL": "Colombia",
    "CZE": "Czech Republic",
    "DEU": "Germany",
    "DNK": "Denmark",
    "DOM": "Dominican Republic",
    "ESP": "Spain",
    "FIN": "Finland",
    "FRA": "France",
    "GBR": "United Kingdom",
    "GLP": "Guadeloupe",
    "GRC": "Greece",
    "GTM": "Guatemala",
    "HKG": "Hong Kong",
    "HND": "Honduras",
    "HRV": "Croatia",
    "HUN": "Hungary",
    "IDN": "Indonesia",
    "IND": "India",
    "IRL": "Ireland",
    "ISR": "Israel",
    "ITA": "Italy",
    "JPN": "Japan",
    "KAZ": "Kazakhstan",
    "KGZ": "Kyrgyzstan",
    "KHM": "Cambodia",
    "KOR": "South Korea",
    "LAO": "Laos",
    "LKA": "Sri Lanka",
    "MAC": "Macao",
    "MAR": "Morocco",
    "MDG": "Madagascar",
    "MEX": "Mexico",
    "MKD": "North Macedonia",
    "MMR": "Myanmar",
    "MNE": "Montenegro",
    "MNG": "Mongolia",
    "MUS": "Mauritius",
    "MYS": "Malaysia",
    "NAM": "Namibia",
    "NCL": "New Caledonia",
    "NER": "Niger",
    "NGA": "Nigeria",
    "NLD": "Netherlands",
    "NZL": "New Zealand",
    "PAK": "Pakistan",
    "PAN": "Panama",
    "PER": "Peru",
    "PHL": "Philippines",
    "POL": "Poland",
    "PRI": "Puerto Rico",
    "PRK": "North Korea",
    "PRT": "Portugal",
    "REU": "Réunion",
    "ROU": "Romania",
    "RUS": "Russia",
    "SEN": "Senegal",
    "SRB": "Serbia",
    "SVK": "Slovakia",
    "SVN": "Slovenia",
    "SWE": "Sweden",
    "THA": "Thailand",
    "TJK": "Tajikistan",
    "TUR": "Türkiye",
    "TWN": "Taiwan",
    "TZA": "Tanzania",
    "UKR": "Ukraine",
    "USA": "United States",
    "UZB": "Uzbekistan",
    "VNM": "Vietnam",
    "XKX": "Kosovo",
    "ZAF": "South Africa",
    "ZMB": "Zambia",
    "ZWE": "Zimbabwe",
}

CT_TIER_A_KM = 5.0  # exact-name links must also be geographically coincident
CT_TIER_B_KM = 2.0  # geo-first links must be practically on top of the site
CT_TIER_B_FUZZ = 80.0  # …and still name-plausible


def _haversine_km(lat1, lon1, lat2, lon2) -> float:
    import math

    p = math.pi / 180
    a = (
        0.5
        - math.cos((lat2 - lat1) * p) / 2
        + math.cos(lat1 * p)
        * math.cos(lat2 * p)
        * (1 - math.cos((lon2 - lon1) * p))
        / 2
    )
    return 2 * 6371 * math.asin(math.sqrt(a))


def pull_ct_plants(engine) -> pd.DataFrame:
    """One row per distinct CT coal plant, from the coal matview.

    capacity is the LATEST non-zero month, not MAX: 572 CT ids vary over time
    and 485 have at least one zero month — MAX would stamp a permanent
    historical peak into the denominator.
    """
    sql_text = """
        SELECT climatetrace_id::text AS plant_code,
               MAX(plant_name)   AS plant_name,
               MAX(country_code) AS iso3,
               MAX(latitude)     AS latitude,
               MAX(longitude)    AS longitude,
               MAX(fuel_type)    AS ct_fuel,
               (array_agg(capacity_mw ORDER BY timestamp_ms DESC)
                  FILTER (WHERE capacity_mw > 0))[1] AS capacity_mw
        FROM mv_climatetrace_coal_monthly
        WHERE climatetrace_id IS NOT NULL
        GROUP BY climatetrace_id
    """
    with engine.connect() as conn:
        conn.execute(text("SET LOCAL statement_timeout = '120s'"))
        df = pd.read_sql(text(sql_text), conn)
    if pd.api.types.is_numeric_dtype(df["plant_code"]):
        # A lost ::text lets pandas infer int64 → to_sql would rebuild the
        # column as bigint for EVERY source.
        raise TypeError(f"CT plant_code must be text, got {df['plant_code'].dtype}")
    logger.info(f"CT: {len(df):,} distinct coal plants pulled")
    return df


def _is_live_coal_site(loc_id: str) -> bool:
    """At least one GCPT unit that is not cancelled/shelved.

    A cancelled paper project can share coordinates (and even an exact name)
    with a real plant: the GPPD-purge verification caught 'Porto do Itaqui'
    linked to the never-built Maranhão São Luís proposal, 6 Jänschwalde units
    linked to the cancelled Vattenfall expansion instead of the operating
    3,000 MW plant next door, and 8 CT plants linked to cancelled proposals.
    Pipeline auto-links must never point at a site that only exists on paper —
    those cases go to review, where a human (or an explicit decision) can
    still link them deliberately.
    """
    t = gemref.load_tables()
    u = t["units"]
    mine = u[(u["gem_location_id"] == loc_id) & u["is_coal"]]
    return bool((~mine["status"].astype(str).str.lower().isin(["cancelled", "shelved"])).any())


def _ct_country_index(country: str) -> tuple[dict, list]:
    """(name index, location list) for one GEM country.

    The name index maps normalized name/alias → SET of location ids — unlike
    gem_reference.name_index it keeps collisions visible: 53 CT names are
    ambiguous in-country and must go to review, not to whichever location wins
    a dict race. The location list is [(loc_id, lat, lon, is_coal, names)]
    for the proximity tier.
    """
    t = gemref.load_tables()
    locs = t["locations"]
    sub = locs[locs["country"] == country]
    name_idx: dict[str, set] = {}
    loc_list = []
    for r in sub.itertuples():
        names = [r.name]
        for extra in (r.name_other, r.name_local):
            if isinstance(extra, str) and extra.strip():
                names.extend(p.strip() for p in extra.split(",") if p.strip())
        for nm in names:
            key = normalize_for_comparison(nm)
            if key:
                name_idx.setdefault(key, set()).add(r.gem_location_id)
        is_coal = gemref._site_attrs(r.gem_location_id)["_is_coal"] and _is_live_coal_site(
            r.gem_location_id
        )
        if pd.notna(r.latitude) and pd.notna(r.longitude):
            loc_list.append(
                (
                    r.gem_location_id,
                    float(r.latitude),
                    float(r.longitude),
                    is_coal,
                    names,
                )
            )
    return name_idx, loc_list


_UNIT_GROUP_SUFFIX = _re_npp.compile(r"\s+[A-Z]{1,2}$")


def _link_coal_site(
    name, lat, lon, name_idx: dict, loc_list: list, prefer_operating: bool = False
):
    """(GEM location, tier) for a plant with its own coordinates, or None.

    Tier 'name-geo': normalized exact name resolves to exactly ONE in-country
    location, that location is a live coal site, and it lies within
    CT_TIER_A_KM. Tier 'geo-fuzzy': nearest live in-country COAL location
    within CT_TIER_B_KM whose name/alias fuzzes >= CT_TIER_B_FUZZ (with
    prefer_operating, the best such site within the radius instead).
    """
    if pd.isna(lat) or pd.isna(lon):
        return None
    q = normalize_for_comparison(str(name))
    keys = [q]
    if prefer_operating:
        # OE names unit groups as a letter suffix ('Muja CD', 'Muja AB'), which
        # GEM files under the station name ('Muja power station'); the exact
        # name is still tried first, so 'Loy Yang A' keeps its own site.
        stem = _UNIT_GROUP_SUFFIX.sub("", q)
        if stem and stem != q:
            keys.append(stem)
    for key in keys:
        hits = name_idx.get(key, set())
        if len(hits) != 1:
            continue
        loc = gemref.location(next(iter(hits)))
        if (
            loc
            and loc["_is_coal"]
            and _is_live_coal_site(loc["gem_location_id"])
            and pd.notna(loc["lat"])
            and _haversine_km(lat, lon, loc["lat"], loc["lon"]) < CT_TIER_A_KM
        ):
            return loc, "name-geo"
    # max over normalized AND raw forms: the normalizer strips 'power
    # station', which leaves short stems whose ratios are brittle ('Alfa' vs
    # 'Alpha' = 67 normalized, 92 raw). Geography is the primary gate here;
    # the name check only confirms plausibility.
    raw_q = str(name).casefold()

    def _score(names):
        return max(
            max(
                fuzz.token_sort_ratio(q, normalize_for_comparison(nm)),
                fuzz.token_sort_ratio(raw_q, str(nm).casefold()),
            )
            for nm in names
        )

    near = []
    for loc_id, glat, glon, is_coal, names in loc_list:
        if not is_coal:
            continue
        d = _haversine_km(lat, lon, glat, glon)
        if d < CT_TIER_B_KM:
            near.append((d, loc_id, names))
    if not near:
        return None
    if prefer_operating:
        # GEM stacks sibling sites on ONE coordinate (Callide power station
        # and the retired Callide Oxyfuel demo, alias 'Callide A', share a
        # point), so nearest is a list-order coin flip and unit letters make
        # the name score favour the wrong sibling ('Callide B' ~ 'Callide A').
        # Among name-plausible sites: operating coal, then name, then distance.
        ranked = []
        for d, loc_id, names in near:
            score = _score(names)
            if score >= CT_TIER_B_FUZZ:
                operating = gemref._site_attrs(loc_id)["capacity_mw"] is not None
                ranked.append(((not operating, -score, d), loc_id))
        if not ranked:
            return None
        pick = min(ranked)[1]
    else:
        d, pick, names = min(near, key=lambda t: t[0])
        if _score(names) < CT_TIER_B_FUZZ:
            return None
    loc = gemref.location(pick)
    if loc and loc["_is_coal"] and _is_live_coal_site(pick):
        return loc, "geo-fuzzy"
    return None


_CT_TIER_METHOD = {
    "name-geo": ("ct-name-geo", "high"),
    "geo-fuzzy": ("ct-geo-fuzzy", "medium"),
    "gem-id": ("ct-gem-id", "high"),
}
_OE_TIER_METHOD = {
    "name-geo": ("oe-name-geo", "high"),
    "geo-fuzzy": ("oe-geo-fuzzy", "medium"),
}


def _pull_oe_coal_facilities(engine) -> set[str]:
    """OE facilities with any coal fueltech (the tracker reads OE coal only)."""
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT DISTINCT facility_name FROM oe_facility_generation_data "
                "WHERE fueltech IN ('coal_black', 'coal_brown')"
            )
        ).fetchall()
    return {r[0] for r in rows}


def link_oe_to_gem(oe_rows: pd.DataFrame, coal_facilities: set[str]) -> pd.DataFrame:
    """Give OE's coordinate-matched COAL rows a GEM identity where one is certain.

    OE plants arrive with their own coordinates, so match_direct places them
    and the fuzzy GEM stage never sees them — without this every Australian
    plant stays unlinked and the tracker falls back to Climate TRACE for all
    of them. Same gates as the CT lane; a linked row takes GEM coords, coal
    attributes and site capacity like any GEM-matched row. Gas/distillate
    facilities are never linked: the tracker reads OE coal fueltechs only,
    so a gas unit on a retired coal site (Swanbank E) would blank the site
    by displacing its CT fallback. Unlinked rows keep OE's coordinates and
    get review candidates later.
    """
    if oe_rows.empty:
        return oe_rows
    out = oe_rows.copy()
    for col in ("gem_location_id", "coal_type", "combustion_tech", "capacity_mw"):
        out[col] = out[col].astype(object)
    name_idx, loc_list = _ct_country_index("Australia")
    n = {"name-geo": 0, "geo-fuzzy": 0}
    for idx, r in out.iterrows():
        if r["plant_name"] not in coal_facilities:
            continue
        linked = _link_coal_site(
            r["plant_name"],
            r["latitude"],
            r["longitude"],
            name_idx,
            loc_list,
            prefer_operating=True,
        )
        if linked is None:
            continue
        loc, tier = linked
        method, conf = _OE_TIER_METHOD[tier]
        out.loc[idx, "gem_location_id"] = loc["gem_location_id"]
        out.loc[idx, "ref_source"] = "GEM"
        out.loc[idx, "ref_matched_name"] = loc["name"]
        out.loc[idx, "matching_method"] = method
        out.loc[idx, "confidence"] = conf
        out.loc[idx, "latitude"] = loc["lat"]
        out.loc[idx, "longitude"] = loc["lon"]
        out.loc[idx, "coal_type"] = loc["coal_type"]
        out.loc[idx, "combustion_tech"] = loc["combustion_tech"]
        out.loc[idx, "capacity_mw"] = loc["capacity_mw"]
        n[tier] += 1
    logger.info(
        f"  OE → GEM: {n['name-geo']} oe-name-geo + {n['geo-fuzzy']} oe-geo-fuzzy "
        f"linked, {len(out) - sum(n.values())} left for review (of {len(out)})"
    )
    return out


CT_GEM_LINKS_CSV = get_crosswalk_dir() / "ct_gem_crosswalk.csv"


def load_ct_gem_links(path: Path = CT_GEM_LINKS_CSV) -> pd.DataFrame:
    """Climate TRACE's own CT → GEM links (`ct_gem_crosswalk.csv`, committed).

    One row per (climatetrace_id, gem_id); `gem_id_kind` says whether the id
    is a GEM unit (G…) or location (L…). Validated by `ct_gem_links_frame`,
    the same check the Neon loader applies, so a malformed id fails the build
    instead of leaving its plant quietly unlinked. See src/ct_gem_crosswalk.py.
    """
    if not path.exists():
        raise FileNotFoundError(
            f"{path} not found — it is committed; restore it or re-run "
            "scripts/extract_ct_gem_crosswalk.py"
        )
    return ct_gem_links_frame(pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""]))


def _ct_gem_locations(links: pd.DataFrame) -> dict[str, set[str]]:
    """Climate TRACE plant id → the GEM locations its published links name.

    A unit link counts as its unit's location. Ids missing from the GEM
    mirror drop out (usually units GEM has since removed); their count is
    logged, since a plant that named a dropped site as well can then look as
    if it names only one.
    """
    tables = gemref.load_tables()
    unit_loc = dict(zip(tables["units"]["gem_unit_id"], tables["units"]["gem_location_id"]))
    known_locs = set(tables["locations"].index)
    out: dict[str, set[str]] = {}
    dropped = 0
    for ct_id, gem_id, kind in zip(links["climatetrace_id"], links["gem_id"], links["gem_id_kind"]):
        loc = gem_id if kind == "location" else unit_loc.get(gem_id)
        if isinstance(loc, str) and loc in known_locs:
            out.setdefault(str(ct_id), set()).add(loc)
        else:
            dropped += 1
    logger.info(
        f"Climate TRACE GEM links: {len(links):,} links for {len(out):,} plants; "
        f"{dropped:,} name GEM ids missing from the mirror"
    )
    return out


def _link_by_ct_gem_id(country: str, loc_ids: set[str]) -> dict | None:
    """The GEM location Climate TRACE itself names for this plant, or None.

    Only a site in the plant's own country with an OPERATING coal unit and
    coordinates counts (the linked row takes GEM's coordinates, so a site
    without them would take the plant off the map): Climate TRACE also names retired US coal sites that now burn gas
    (Johnsonville, Colbert), and linking those would show gas as coal. A
    plant naming several such sites (Hengyun-C and -D, Cebu and Toledo) stays
    open: a crosswalk row links one site, and neither the name nor the
    coordinates reliably pick the right one (Climate TRACE's "Dera Ghazi Khan
    Cement" sits on the same company's Hub Cement site).
    """
    sites = [gemref.location(L) for L in sorted(loc_ids)]
    sites = [
        s
        for s in sites
        if s
        and s["country"] == country
        and s["capacity_mw"] is not None
        and pd.notna(s["lat"])
        and pd.notna(s["lon"])
    ]
    return sites[0] if len(sites) == 1 else None


def match_ct(ct_df: pd.DataFrame, ct_gem_links: pd.DataFrame) -> pd.DataFrame:
    """Fully-formed crosswalk rows for every CT coal plant.

    Tier CT-A ('ct-name-geo', high): normalized exact name resolves to exactly
    ONE in-country GEM location, that location has GCPT (coal) units, and it
    lies within CT_TIER_A_KM of CT's coordinates.
    Tier CT-B ('ct-geo-fuzzy', medium): nearest in-country COAL location within
    CT_TIER_B_KM whose name/alias fuzzes >= CT_TIER_B_FUZZ.
    Tier CT-C ('ct-gem-id', high): for a plant A and B leave open, the GEM
    location Climate TRACE's own published links name (`ct_gem_links`, see
    `_link_by_ct_gem_id`), however far Climate TRACE's coordinates are from
    GEM's. Climate TRACE places some plants 10–230 km from GEM's site (Jiaozuo
    Danhe, Xinfeng), so A refuses an exact name, and the plant showed as
    "GEM record only" on the tracker (tracker issue #11).
    Everything else stays unlinked with top-3 candidates and keeps CT's own
    coordinates and capacity, so no plant leaves the map.
    """
    unmapped = sorted(set(ct_df["iso3"]) - set(CT_ISO3_TO_GEM_COUNTRY))
    if unmapped:
        raise ValueError(
            f"CT country codes missing from CT_ISO3_TO_GEM_COUNTRY: {unmapped} — "
            "map them (GEM spelling!) before rebuilding"
        )
    gem_locs_by_ct = _ct_gem_locations(ct_gem_links)
    rows = []
    n_a = n_b = n_c = n_open = 0
    for country, sub in ct_df.groupby(ct_df["iso3"].map(CT_ISO3_TO_GEM_COUNTRY)):
        name_idx, loc_list = _ct_country_index(country)
        for r in sub.itertuples():
            base = {c: None for c in OUTPUT_COLUMNS}
            base.update(
                plant_name=r.plant_name,
                plant_code=r.plant_code,
                source_system="CT",
                source_country=country,
                latitude=r.latitude,
                longitude=r.longitude,
                capacity_mw=float(r.capacity_mw) if pd.notna(r.capacity_mw) else None,
                capacity_source="CT",
                not_in_gem=False,
            )
            q = normalize_for_comparison(str(r.plant_name))
            linked = _link_coal_site(
                r.plant_name, r.latitude, r.longitude, name_idx, loc_list
            )
            if linked is None:
                loc = _link_by_ct_gem_id(country, gem_locs_by_ct.get(str(r.plant_code), set()))
                if loc is not None:
                    linked = (loc, "gem-id")
            if linked is not None:
                loc, tier = linked
                linked = (loc, *_CT_TIER_METHOD[tier])
            if linked is not None:
                loc, method, conf = linked
                base.update(
                    gem_location_id=loc["gem_location_id"],
                    ref_source="GEM",
                    ref_matched_name=loc["name"],
                    matching_method=method,
                    confidence=conf,
                    latitude=loc["lat"],
                    longitude=loc["lon"],
                    coal_type=loc["coal_type"],
                    combustion_tech=loc["combustion_tech"],
                    # capacity stays CT's — see the lane comment above
                )
                if method == "ct-name-geo":
                    n_a += 1
                elif method == "ct-geo-fuzzy":
                    n_b += 1
                else:
                    n_c += 1
            else:
                n_open += 1
                seen: dict[str, tuple[str, float]] = {}
                for key, score, _ in process.extract(
                    q,
                    list(name_idx.keys()),
                    scorer=fuzz.token_sort_ratio,
                    limit=10,
                    score_cutoff=CANDIDATE_CUTOFF,
                ):
                    for loc_id in name_idx[key]:
                        info = gemref.location(loc_id)
                        if info and (loc_id not in seen or seen[loc_id][1] < score):
                            seen[loc_id] = (info["name"], float(score))
                top = sorted(seen.items(), key=lambda kv: -kv[1][1])[:3]
                for i, (loc_id, (nm, score)) in enumerate(top, 1):
                    base[f"candidate_{i}_id"] = loc_id
                    base[f"candidate_{i}_name"] = nm
                    base[f"candidate_{i}_score"] = round(score, 1)
            rows.append(base)
    out = pd.DataFrame(rows, columns=OUTPUT_COLUMNS)
    logger.info(
        f"CT matching: {n_a:,} ct-name-geo + {n_b:,} ct-geo-fuzzy + {n_c:,} ct-gem-id linked, "
        f"{n_open:,} open for review (of {len(out):,})"
    )
    return out


def veto_non_coal_feeds(rows: pd.DataFrame, plants_df: pd.DataFrame) -> pd.DataFrame:
    """Null pipeline links from plants whose own feed reports no coal to coal sites.

    Covers the feeds that carry a per-plant fuel: OCCTO (never reports coal)
    and NPP (DGR fuel section other than THERMAL). Such a link is a name
    collision — four gas/oil '2号機' units fuzzed onto Tosoh Nanyo's
    '第2発電所' alias, BHADRA HPS (hydro, Karnataka) onto the Bhadrak coal
    plant — and it blanks the site in the tracker, which reads these feeds
    for coal only yet drops the site's CT fallback once any feed is linked.
    ONS plants reporting only fuels no GEM tracker here covers (hydro, wind,
    solar, nuclear) lose a pipeline link to ANY site: each such link is a
    namesake — the Itumbiara dam on a bagasse plant in Itumbiara town.
    Human decisions are exempt.
    """
    untracked: set[tuple[str, str]] = set()
    if "ons_untracked_fuel" in plants_df.columns:
        o = plants_df[plants_df["source_system"] == "ONS"]
        untracked = {
            (n, "ONS")
            for n, v in zip(o["plant_name"], o["ons_untracked_fuel"])
            if pd.notna(v) and bool(v)
        }
    non_coal: set[tuple[str, str]] = set()
    if "occto_has_coal" in plants_df.columns:
        o = plants_df[plants_df["source_system"] == "OCCTO"]
        non_coal |= {
            (n, "OCCTO")
            for n, v in zip(o["plant_name"], o["occto_has_coal"])
            if pd.notna(v) and not bool(v)
        }
    if "npp_fuel" in plants_df.columns:
        p = plants_df[plants_df["source_system"] == "NPP"]
        non_coal |= {
            (n, "NPP")
            for n, f in zip(p["plant_name"], p["npp_fuel"])
            if pd.notna(f) and f != "THERMAL"
        }
    if not (non_coal or untracked):
        return rows
    keys = pd.Series(list(zip(rows["plant_name"], rows["source_system"])), index=rows.index)
    pipe = (
        rows["gem_location_id"].notna()
        & ~rows["matching_method"].isin(HUMAN_METHODS)
        & rows["decided_by"].isna()
    )
    kill = [
        i for i in rows.index[pipe & keys.isin(non_coal)]
        if gemref._site_attrs(rows.at[i, "gem_location_id"])["_is_coal"]
    ]
    kill_any = list(rows.index[pipe & keys.isin(untracked)])
    for idx, note in (
        (kill, "auto-link vetoed: non-coal plant fuzzed onto a coal site — needs review"),
        (kill_any, "auto-link vetoed: hydro/wind/solar/nuclear plant fuzzed onto a GEM site — needs review"),
    ):
        if idx:
            rows.loc[idx, ["gem_location_id", "gem_unit_id", "ref_source", "ref_matched_name", "confidence", "matching_method"]] = None
            rows.loc[idx, ["latitude", "longitude", "coal_type", "combustion_tech", "capacity_mw"]] = None
            rows.loc[idx, "note"] = note
    if kill or kill_any:
        logger.info(
            f"non-coal veto: {len(kill)} OCCTO/NPP links to coal sites and "
            f"{len(kill_any)} ONS hydro/wind/solar/nuclear links nulled for review"
        )
    return rows


def build_npp_unit_map(units: pd.DataFrame, crosswalk: pd.DataFrame) -> pd.DataFrame:
    """One GEM location per India (plant, unit): the NPP rows of unit_gem_map.

    The crosswalk is plant-grained, so a DGR plant whose units GEM files under
    two sites (BARH STPS -> Barh I + Barh II after the 2022 rename, ANPARA TPS
    -> Anpara + Anpara-D, DURGAPUR STEEL TPS) cannot be linked at all there.
    The curated GIPT file maps every DGR unit to a GEM unit, so units are
    placed from it ('gipt-unit'). Our reviewed file (NPP_REVIEWED_CSV) replaces
    GIPT for the units it lists ('source-id-reviewed'): a DGR plant renamed after
    GIPT was made (THAMMINAPATNAM TPS -> MEENAKSHI ENERGY LTD) or a GIPT unit ID
    GEM does not have (NIGRI TPP). Units neither covers inherit their plant's
    crosswalk link ('crosswalk-plant'); the rest stay unmapped.
    A plant whose crosswalk row is marked not_in_gem (a person decided the NPP
    row has no GEM plant of its own, e.g. the grid-export meter of a captive
    plant) is left out entirely: neither GIPT nor the fallback places its units.
    `units` holds the distinct (plant, unit) pairs of mv_npp_unit_monthly.
    """
    u2l = dict(
        zip(gemref.load_tables()["units"]["gem_unit_id"], gemref.load_tables()["units"]["gem_location_id"])
    )
    gipt = pd.read_csv(NPP_GIPT_CSV)
    gipt = gipt[gipt["Type"].astype(str).str.lower() == "coal"]
    by_norm = {_norm_npp_name(n): n for n in sorted(units["plant"].dropna().unique())}
    gipt = gipt.assign(
        plant=gipt["DGR plant name"].map(lambda n: by_norm.get(_norm_npp_name(n))),
        unit=gipt["DGR unit"].astype(str).str.strip(),
        gem_unit_id=gipt["GEM unit/phase ID"],
        gem_location_id=gipt["GEM unit/phase ID"].map(u2l),
    ).dropna(subset=["plant", "gem_location_id"])
    reviewed = pd.read_csv(NPP_REVIEWED_CSV, dtype=str, keep_default_na=False)
    check_reviewed(NPP_REVIEWED_CSV, reviewed, gemref.load_tables()["units"], ["plant", "unit"])
    if (reviewed["gem_unit_ids"].str.split().str.len() != 1).any():
        raise ValueError(f"{NPP_REVIEWED_CSV.name}: each DGR unit is one GEM unit")
    reviewed_keys = pd.MultiIndex.from_frame(reviewed[["plant", "unit"]])
    unseen = ~reviewed_keys.isin(pd.MultiIndex.from_frame(units[["plant", "unit"]]))
    if unseen.any():
        logger.warning(
            f"{NPP_REVIEWED_CSV.name}: {int(unseen.sum())} reviewed (plant, unit) rows match no DGR unit "
            f"and place nothing: {reviewed_keys[unseen].tolist()[:5]}"
        )
    # A reviewed row settles its unit, so GIPT's row for it is dropped before
    # the clash check: the review can fix a GIPT unit that sits on two sites.
    gipt = gipt[~pd.MultiIndex.from_frame(gipt[["plant", "unit"]]).isin(reviewed_keys)]
    clash = gipt.groupby(["plant", "unit"])["gem_location_id"].nunique()
    if (clash > 1).any():
        raise ValueError(
            f"GIPT maps a DGR unit to more than one GEM location: {clash[clash > 1].index.tolist()[:5]}"
        )
    gipt = gipt.drop_duplicates(["plant", "unit"])[["plant", "unit", "gem_location_id", "gem_unit_id"]]
    gipt = pd.concat(
        [
            gipt.assign(map_source="gipt-unit"),
            reviewed[["plant", "unit", "gem_location_id"]].assign(
                gem_unit_id=reviewed["gem_unit_ids"], map_source=REVIEWED_UNIT
            ),
        ],
        ignore_index=True,
    )
    npp = crosswalk[crosswalk["source_system"] == "NPP"]
    plant_link = npp[npp["gem_location_id"].notna()].set_index("plant_name")["gem_location_id"].to_dict()
    not_in_gem = set(npp.loc[npp["not_in_gem"].fillna(False).astype(bool), "plant_name"])
    pairs = units[["plant", "unit"]].drop_duplicates()
    excluded = pairs["plant"].isin(not_in_gem)
    out = pairs[~excluded].merge(gipt, on=["plant", "unit"], how="left")
    fallback = out["gem_location_id"].isna()
    out.loc[fallback, "gem_location_id"] = out.loc[fallback, "plant"].map(plant_link)
    out.loc[fallback & out["gem_location_id"].notna(), "map_source"] = "crosswalk-plant"
    out = out[out["gem_location_id"].notna()].reset_index(drop=True)
    logger.info(
        f"unit_gem_map NPP: {len(out):,} (plant, unit) rows — "
        f"{(out['map_source'] == 'gipt-unit').sum():,} gipt-unit, "
        f"{(out['map_source'] == REVIEWED_UNIT).sum():,} reviewed, "
        f"{(out['map_source'] == 'crosswalk-plant').sum():,} crosswalk-plant; "
        f"{int(excluded.sum()):,} not_in_gem; {int((~excluded).sum()) - len(out):,} unmapped"
    )
    return out


def npp_unit_gem_rows(npp_map: pd.DataFrame, units: pd.DataFrame) -> pd.DataFrame:
    """India's map in unit_gem_map's shape (source_system 'NPP'); ``units`` gives each unit's fuel."""
    fuel = units.drop_duplicates(["plant", "unit"]).set_index(["plant", "unit"])["fuel_type"]
    key = pd.MultiIndex.from_frame(npp_map[["plant", "unit"]])
    return pd.DataFrame(
        {
            "source_system": "NPP",
            "plant_key": npp_map["plant"],
            "unit_key": npp_map["unit"],
            "gem_location_id": npp_map["gem_location_id"],
            "gem_unit_id": npp_map["gem_unit_id"],
            "gem_unit_ids": npp_map["gem_unit_id"],
            "map_source": npp_map["map_source"],
            "fuel": fuel.reindex(key).to_numpy(),
            "is_coal": (fuel.reindex(key) == "THERMAL").to_numpy(),
            "other_gem_unit_ids": None,
        },
        columns=UNIT_MAP_COLUMNS,
    )


def _pull_npp_units(engine) -> pd.DataFrame:
    """Each (plant, unit) of mv_npp_unit_monthly and its fuel (THERMAL if it ever reported it)."""
    with engine.connect() as conn:
        return pd.read_sql(
            text(
                "SELECT plant, unit, CASE WHEN bool_or(fuel_type = 'THERMAL') THEN 'THERMAL' "
                "ELSE min(fuel_type) END AS fuel_type FROM mv_npp_unit_monthly GROUP BY 1, 2"
            ),
            conn,
        )


def build_unified_crosswalk(
    skip_llm: bool = True,
    sources: list[str] | None = None,
    yes: bool = False,
    grandfather: bool = False,
    migrate_gppd: bool = False,
) -> pd.DataFrame:
    """Run the full pipeline and return the unified crosswalk DataFrame.

    Args:
        skip_llm: If True, skip the LLM matching step.
        sources: If provided, only process these source systems.
                 Results are merged into any existing crosswalk file.
                 If None, process all sources (full rebuild).
        yes: If True, skip interactive confirmations.
    """
    existing = None

    # When running for specific sources, load existing and merge later
    if sources and OUTPUT_FILE.exists():
        existing = pd.read_parquet(OUTPUT_FILE)
        logger.info(f"Loaded existing crosswalk: {len(existing):,} rows")
        # Remove old rows for the requested sources (we'll rebuild them)
        existing = existing[~existing["source_system"].isin(sources)]
        logger.info(
            f"  Kept {len(existing):,} rows (excluded {', '.join(sources)} for rebuild)"
        )
    elif not sources and OUTPUT_FILE.exists():
        logger.info(f"Found existing output: {OUTPUT_FILE}")
        cached = pd.read_parquet(OUTPUT_FILE)
        logger.info(
            f"  {len(cached):,} rows, {cached['latitude'].notna().mean():.1%} with coords"
        )
        logger.info("Delete the file to rebuild, or use --force to overwrite")
        return cached

    engine = _make_engine()
    gemref.load_tables(engine)

    # Step 1: Pull plant names
    logger.info("=" * 60)
    src_label = ", ".join(sources) if sources else "all"
    logger.info(f"Step 1: Pulling distinct plant names from Neon DB ({src_label})...")
    plants_df = pull_plant_names(engine, sources=sources)
    logger.info(f"Total distinct plant entries: {len(plants_df):,}")

    # Step 2: EIA plants GEM codes (src/eia_gem_ids.py). Per plant_code and
    # BEFORE the name de-duplication below: name matching hands every code
    # sharing a name one link, which is how Coal Creek (ND) landed on Coleto
    # Creek (TX). Matched codes leave plants_df, so no later stage (or the
    # name expansion) can emit them a second time.
    id_rows = pd.DataFrame(columns=OUTPUT_COLUMNS)
    is_eia = plants_df["source_system"] == "EIA"
    eia_states = (
        dict(zip(plants_df.loc[is_eia, "plant_code"].astype(str), plants_df.loc[is_eia, "eia_state"]))
        if "eia_state" in plants_df.columns
        else {}
    )
    if is_eia.any():
        id_rows = eia_gem_ids.match_eia_by_gem_id(
            plants_df[is_eia],
            eia_plant_locations(load_snapshot()),
            eia_gem_ids.load_review(),
            OUTPUT_COLUMNS,
        )
        plants_df = plants_df[~(is_eia & plants_df["plant_code"].isin(id_rows["plant_code"]))]
        logger.info(f"EIA linked by GEM's plant code: {len(id_rows):,} plants")

    # Save full EIA plant_code→plant_name mapping before dedup
    # (multiple plant_codes can share the same name; we expand back after matching)
    eia_code_map = plants_df.loc[
        plants_df["source_system"] == "EIA", ["plant_name", "plant_code"]
    ].copy()

    # Deduplicate (plant_name, source_system) — keep first (preserves OE lat/lon)
    plants_df = plants_df.drop_duplicates(
        subset=["plant_name", "source_system"], keep="first"
    )
    logger.info(
        f"After dedup: {len(plants_df):,} unique (plant_name, source_system) pairs"
    )

    # Step 3a: Direct matching (OE embedded coords + NPP via GIPT crosswalk)
    logger.info("=" * 60)
    logger.info("Step 3: Direct matching (OE embedded coords + NPP-GIPT)...")
    exact_oe = match_direct(plants_df)
    if not exact_oe.empty:
        exact_oe = link_oe_to_gem(exact_oe, _pull_oe_coal_facilities(engine))
    exact_npp = match_npp_via_gipt(plants_df)
    exact_df = (
        pd.concat([exact_oe, exact_npp], ignore_index=True)
        if not exact_npp.empty
        else exact_oe
    )
    logger.info(
        f"Direct matches: OE={len(exact_oe):,} + NPP-GIPT={len(exact_npp):,} = {len(exact_df):,}"
    )

    # Determine unmatched
    matched_keys = (
        set(zip(exact_df["plant_name"], exact_df["source_system"]))
        if not exact_df.empty
        else set()
    )
    unmatched_mask = ~plants_df.apply(
        lambda r: (r["plant_name"], r["source_system"]) in matched_keys, axis=1
    )
    unmatched_1 = plants_df[unmatched_mask]
    logger.info(f"Unmatched after exact: {len(unmatched_1):,}")

    # Step 4: Rapidfuzz matching (GEM)
    logger.info("=" * 60)
    logger.info("Step 4: Rapidfuzz matching (GEM)...")
    gem_df = match_rapidfuzz(unmatched_1, ref_sources=["GEM"])
    logger.info(f"GEM matches: {len(gem_df):,}")
    _log_per_source(gem_df, unmatched_1, "GEM rapidfuzz")

    # Update unmatched after GEM
    gem_keys = (
        set(zip(gem_df["plant_name"], gem_df["source_system"]))
        if not gem_df.empty
        else set()
    )
    all_matched_gem = matched_keys | gem_keys
    unmatched_after_gem = plants_df[
        ~plants_df.apply(
            lambda r: (r["plant_name"], r["source_system"]) in all_matched_gem, axis=1
        )
    ]
    logger.info(f"Unmatched after GEM: {len(unmatched_after_gem):,}")

    # Step 5: GPPD matching REMOVED (2026-09-15, user decision): GEM is the
    # sole reference. Existing GPPD-referenced rows were converted (or opened
    # for review) by the one-off migrate_gppd_to_gem pass — see --migrate-gppd.
    gppd_df = pd.DataFrame(columns=OUTPUT_COLUMNS)
    all_matched = all_matched_gem
    unmatched_2 = unmatched_after_gem
    logger.info(f"Unmatched after GEM (GPPD stage removed): {len(unmatched_2):,}")

    # Step 6: LLM matching
    llm_df = pd.DataFrame(columns=OUTPUT_COLUMNS)
    if not skip_llm and not unmatched_2.empty:
        logger.info("=" * 60)
        logger.info("Step 6: LLM matching (Gemini)...")

        n_plants = len(unmatched_2)
        est_cost = n_plants * 0.001  # rough estimate: ~$0.001 per plant
        logger.info(f"LLM matching will process {n_plants:,} plants")
        logger.info(f"Estimated cost: ~${est_cost:.2f}")
        if yes:
            confirm = "y"
        else:
            confirm = input(
                f"Proceed with LLM matching for {n_plants:,} plants (~${est_cost:.2f})? [y/N] "
            )
        if confirm.strip().lower() == "y":
            llm_df = match_llm(unmatched_2)
            logger.info(f"LLM matches: {len(llm_df):,}")
            _log_per_source(llm_df, unmatched_2, "LLM")
        else:
            logger.info("LLM matching skipped by user")
    elif skip_llm:
        logger.info("Step 6: Skipped (--no-llm flag)")

    # Step 7: Combine and save
    logger.info("=" * 60)
    logger.info("Step 7: Combining results...")

    # Build rows for still-unmatched plants (null coords)
    llm_keys = (
        set(zip(llm_df["plant_name"], llm_df["source_system"]))
        if not llm_df.empty
        else set()
    )
    final_matched = all_matched | llm_keys
    still_unmatched = plants_df[
        ~plants_df.apply(
            lambda r: (r["plant_name"], r["source_system"]) in final_matched, axis=1
        )
    ]

    unmatched_rows = []
    for _, row in still_unmatched.iterrows():
        unmatched_rows.append(
            {
                "plant_name": row["plant_name"],
                "plant_code": row.get("plant_code"),
                "source_system": row["source_system"],
                "latitude": None,
                "longitude": None,
                "ref_source": None,
                "matching_method": None,
                "confidence": None,
                "ref_matched_name": None,
                "reasoning": None,
                "coal_type": None,
                "combustion_tech": None,
                "capacity_mw": None,
            }
        )
    unmatched_df = pd.DataFrame(unmatched_rows, columns=OUTPUT_COLUMNS)

    new_rows = pd.concat(
        [exact_df, gem_df, gppd_df, llm_df, unmatched_df], ignore_index=True
    )

    entsoe_gen_by_plant = (
        plants_df[plants_df["source_system"] == "ENTSOE"]
        .set_index("plant_name")["entsoe_gen_mwh"]
        .to_dict()
        if "entsoe_gen_mwh" in plants_df.columns
        else {}
    )
    # Expand EIA rows: if multiple plant_codes share the same plant_name,
    # create one crosswalk row per plant_code (all sharing the same coords)
    eia_rows = new_rows[new_rows["source_system"] == "EIA"]
    non_eia_rows = new_rows[new_rows["source_system"] != "EIA"]
    if not eia_rows.empty and not eia_code_map.empty:
        # Drop the single plant_code from matching, re-join with full mapping
        eia_expanded = eia_rows.drop(columns=["plant_code"]).merge(
            eia_code_map,
            on="plant_name",
            how="left",
        )
        new_rows = pd.concat([non_eia_rows, eia_expanded], ignore_index=True)
        n_added = len(new_rows) - len(non_eia_rows) - len(eia_rows)
        if n_added > 0:
            logger.info(
                f"Expanded {n_added} additional EIA rows for duplicate plant names"
            )
    new_rows = eia_gem_ids.veto_cross_state(new_rows, eia_states)
    new_rows = pd.concat([new_rows, id_rows], ignore_index=True)
    eia_keys = new_rows.loc[new_rows["source_system"] == "EIA", "plant_code"]
    if eia_keys.duplicated().any() or eia_keys.isna().any():
        raise ValueError(
            f"EIA rows must be one per plant_code: duplicated {eia_keys[eia_keys.duplicated()].tolist()[:5]}, "
            f"{int(eia_keys.isna().sum())} without a code"
        )

    # --- GEM identity ------------------------------------------------------
    # Order matters: decisions are keyed on plant_code for EIA (hence after the
    # expansion); derivation stamps SITE capacity, which the ENTSO-E division
    # then apportions per unit; and both must run on new_rows only — rows
    # carried over from the existing parquet are already divided.
    # Climate TRACE: parallel lane (see the CT section). Rows arrive fully
    # formed (coords, capacity_source='CT', source_country, candidates) and
    # only pass through the tier-0 decision re-apply below.
    if sources is None or "CT" in sources:
        ct_rows = match_ct(pull_ct_plants(engine), load_ct_gem_links())
        new_rows = pd.concat([new_rows, ct_rows], ignore_index=True)

    new_rows["not_in_gem"] = new_rows["not_in_gem"].fillna(False).astype(bool)
    new_rows = _stamp_source_country(new_rows, plants_df)
    new_rows = apply_decisions(new_rows, load_existing_decisions(engine))
    if grandfather:
        with engine.connect() as conn:
            live = pd.read_sql("SELECT * FROM plant_crosswalk", conn)
        new_rows = grandfather_legacy(new_rows, live)
    if migrate_gppd:
        # One-off GPPD purge (see migrate_gppd_to_gem). Runs AFTER tier-0 so
        # legacy-frozen GPPD rows are visible to it, BEFORE derivation and the
        # ENTSO-E division so migrated capacities are apportioned normally.
        with engine.connect() as conn:
            live_gppd = pd.read_sql(
                "SELECT * FROM plant_crosswalk WHERE ref_source = 'GPPD'", conn
            )
        new_rows = migrate_gppd_to_gem(new_rows, live_gppd)
    npp_fuel_by_name = (
        plants_df[plants_df["source_system"] == "NPP"]
        .set_index("plant_name")["npp_fuel"]
        .to_dict()
        if "npp_fuel" in plants_df.columns
        else {}
    )
    new_rows = derive_from_gem(new_rows, npp_fuel_by_name)
    new_rows = _divide_entsoe_site_capacity(new_rows, entsoe_gen_by_plant)

    # Merge with existing crosswalk when running for specific sources
    if existing is not None:
        unified = pd.concat([existing, new_rows], ignore_index=True)
        logger.info(
            f"Merged {len(new_rows):,} new rows with {len(existing):,} existing → {len(unified):,} total"
        )
    else:
        unified = new_rows

    # Japanese capacity comes from HJKS coal rated outputs, keyed by plant
    # code. Only when OCCTO was rebuilt (or a full run): rows carried over
    # from the existing parquet already hold their override, and the code
    # pull scans a ~12M-row table.
    if (sources is None or "OCCTO" in sources) and (
        unified["source_system"] == "OCCTO"
    ).any():
        unified = _apply_hjks_occto_capacity(unified, _pull_occto_plant_codes(engine))

    # Central paper-project veto: any PIPELINE link (human decisions exempt)
    # to a location whose GCPT units are all cancelled/shelved is nulled and
    # sent to review — the Itaqui/Jänschwalde/Bansagar name-collision class.
    # Mirrors verify gate G-LIVE, applied to every past and future stage.
    # GEM-code links are exempt: GEM itself puts the plant there, and a gas
    # plant on a site whose only coal unit was cancelled is real (Lansing
    # REO Town, EIA 58427), not a name collision.
    _pipe = (
        unified["gem_location_id"].notna()
        & ~unified["matching_method"].isin(HUMAN_METHODS | {eia_gem_ids.METHOD})
        & unified["decided_by"].isna()
    )
    _dead = unified.loc[_pipe, "gem_location_id"].map(
        lambda L: not _is_live_coal_site(L) and gemref._site_attrs(L)["_is_coal"]
    )
    _kill = _dead[_dead].index
    if len(_kill):
        unified.loc[_kill, ["gem_location_id", "gem_unit_id", "ref_source", "ref_matched_name", "confidence"]] = None
        unified.loc[_kill, "matching_method"] = None
        unified.loc[_kill, "note"] = "auto-link vetoed: GEM site is a cancelled/shelved paper project — needs review"
        logger.info(f"paper-project veto: {len(_kill)} pipeline links nulled for review")

    unified = veto_non_coal_feeds(unified, plants_df)

    unified = _stamp_capacity_source(unified)
    unified["not_in_gem"] = unified["not_in_gem"].fillna(False).astype(bool)
    unified = add_candidates(unified, plants_df)
    unified = unified[OUTPUT_COLUMNS]

    # Save
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    unified.to_parquet(OUTPUT_FILE, index=False)
    logger.info(f"Saved {len(unified):,} rows to {OUTPUT_FILE}")
    # unit_gem_map: one file for every source, India included (src/unit_gem_map.py).
    # A partial rebuild (--sources) replaces only the rebuilt sources' rows.
    gem_units = gemref.load_tables()["units"]
    parts, rebuilt = [], set()
    if sources is None or "NPP" in sources:
        npp_units = _pull_npp_units(engine)
        parts.append(npp_unit_gem_rows(build_npp_unit_map(npp_units, unified), npp_units))
        rebuilt.add("NPP")
    if sources is None or "EIA" in sources:
        built = eia_unit_map.build_from_db(engine, gem_units, unified)
        if built is not None:
            parts.append(built[0])
            rebuilt.add("EIA")
    if sources is None or "OE" in sources:
        built_oe = oe_unit_map.build_from_db(engine, gem_units, unified)
        if built_oe is not None:
            parts.append(built_oe)
            rebuilt.add("OE")
    if sources is None or "OCCTO" in sources:
        parts.append(occto_unit_map.build_from_db(engine, gem_units, unified))
        rebuilt.add("OCCTO")
    if sources is None or "ENTSOE" in sources:
        parts.append(entsoe_unit_map.build_from_db(engine, gem_units, unified))
        rebuilt.add("ENTSOE")
    for reviewed in reviewed_unit_map.SOURCES:  # Brazil (ONS), Chile
        if sources is None or reviewed.system in sources:
            parts.append(reviewed_unit_map.build_from_db(engine, reviewed, gem_units, unified))
            rebuilt.add(reviewed.system)
    if parts:
        if sources is not None and UNIT_MAP_FILE.exists():
            kept = pd.read_parquet(UNIT_MAP_FILE)
            parts.append(kept[~kept["source_system"].isin(rebuilt)])
        unit_map = pd.concat(parts, ignore_index=True)
        # Converted units: coal until their last coal month, the twin after (tracker #10).
        unit_map = conversion_boundaries.apply_boundaries(
            unit_map, gem_units, conversion_boundaries.load_decisions()
        )
        unit_map.to_parquet(UNIT_MAP_FILE, index=False)
        logger.info(f"Saved {len(unit_map):,} rows to {UNIT_MAP_FILE}")

    # Summary
    logger.info("=" * 60)
    logger.info("Summary:")
    logger.info(f"  Total plants:    {len(unified):,}")
    coverage = unified["latitude"].notna().mean()
    logger.info(
        f"  With coords:     {unified['latitude'].notna().sum():,} ({coverage:.1%})"
    )
    logger.info(
        f"  Without coords:  {unified['latitude'].isna().sum():,} ({1 - coverage:.1%})"
    )
    logger.info("\n  By source_system:")
    for src in unified["source_system"].unique():
        subset = unified[unified["source_system"] == src]
        n = len(subset)
        cov = subset["latitude"].notna().mean()
        logger.info(f"    {src:8s}: {n:6,} plants, {cov:.1%} coverage")
    logger.info("\n  By matching_method:")
    for method, count in unified["matching_method"].value_counts(dropna=False).items():
        label = method if pd.notna(method) else "unmatched"
        logger.info(f"    {label:12s}: {count:,}")

    return unified


def main():
    import argparse

    valid_sources = list(SOURCE_COUNTRIES.keys())

    parser = argparse.ArgumentParser(
        description="Build unified plant coordinate crosswalk"
    )
    parser.add_argument(
        "--no-llm", action="store_true", help="(default) skip the LLM matching step"
    )
    parser.add_argument(
        "--llm",
        action="store_true",
        help="Run the Gemini LLM matching step (off by default since GEM IDs)",
    )
    parser.add_argument(
        "--grandfather",
        action="store_true",
        help="One-off cutover: keep today's name-based GEM matches as `legacy` GEM-ID links",
    )
    parser.add_argument(
        "--migrate-gppd",
        action="store_true",
        help="One-off GPPD purge: geo-link live GPPD rows to GEM as durable decisions; unconfirmable rows go back to open",
    )
    parser.add_argument(
        "--force", action="store_true", help="Overwrite existing output file"
    )
    parser.add_argument(
        "--sources",
        nargs="+",
        choices=valid_sources,
        metavar="SOURCE",
        help=f"Only process specific sources (appends to existing). Choices: {', '.join(valid_sources)}",
    )
    parser.add_argument(
        "--yes", "-y", action="store_true", help="Skip interactive confirmations"
    )
    args = parser.parse_args()

    logger.remove()
    logger.add(sys.stderr, level="INFO")

    if args.force and not args.sources and OUTPUT_FILE.exists():
        OUTPUT_FILE.unlink()
        logger.info(f"Removed existing output: {OUTPUT_FILE}")

    build_unified_crosswalk(
        skip_llm=not args.llm,
        migrate_gppd=args.migrate_gppd,
        sources=args.sources,
        yes=args.yes,
        grandfather=args.grandfather,
    )


if __name__ == "__main__":
    main()
