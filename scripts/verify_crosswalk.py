#!/usr/bin/env python3
"""Regression gates for a freshly built unified_plant_crosswalk.parquet.

Run BEFORE swapping the crosswalk into prod (bootstrap_neon_db.py). Exits
non-zero if any gate fails. Compares against a baseline parquet (default:
the git-committed previous version) so a rebuild cannot silently regress
coverage or reintroduce known-bad matches.

Usage:
    uv run python scripts/verify_crosswalk.py [--baseline PATH]

Gates:
  1. Known-bad LLM cross-border matches (nulled in prod 2026-08-01) must NOT
     carry coordinates from a wrong-country reference again.
  2. Every matched ENTSO-E unit's reference plant must exist in the unit's
     own country (GEM Country/Area or GPPD country).
  3. ENTSO-E per-site capacity: units sharing a reference must sum to that
     reference's nameplate (division invariant), and Germany's fleet total
     must land in a plausible band (site-per-unit stamping inflated it ~3x).
  4. NPP plants whose DGR-2 fuel section is non-THERMAL carry no coal
     metadata (coal_type / combustion_tech / capacity_mw all null).
  4b. OCCTO capacity exemplars carry their HJKS coal rated outputs.
  5. Per-source coordinate coverage must not drop vs the baseline by more
     than 2 percentage points.
"""

import argparse
import subprocess
import sys
import tempfile
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from src import eia_gem_ids  # noqa: E402
from src import eia_unit_map  # noqa: E402
from src import gem_reference as gemref  # noqa: E402
from src.gem_external_ids import eia_plant_locations, load_snapshot  # noqa: E402
from src.unit_gem_map import MAP_FILE as UNIT_MAP_FILE  # noqa: E402
from src.unit_gem_map import COLUMNS as UNIT_MAP_COLUMNS  # noqa: E402
from src.conversion_boundaries import ACTIVE, BOUNDARY_COLUMNS  # noqa: E402
from src.build_crosswalk import (  # noqa: E402
    ENTSOE_AREA_COUNTRIES,
    GPPD_CSV,
    HUMAN_METHODS,
    OUTPUT_FILE,
    _make_engine,
)

# The 8 provably-wrong LLM matches found in the 2026-07 audit (coal units
# matched to plants in the wrong country — one to a German solar farm).
KNOWN_BAD = {
    "EME3_G11__",
    "EDET_G1___",
    "EDET_G4___",
    "EDET_G4____",
    "MÃ\x812_gÃ©p3",  # Hungary's Mátra unit as stored (mojibake; verified vs prod)
    "KS_TGA3",
    "KS_TGA4",
    "KS_TGA5",
}

NON_THERMAL = {"HYDRO", "NUCLEAR", "THER (GT)", "THER (DG)"}


def fleet_capacity_mw(rows: pd.DataFrame) -> float:
    """Fleet capacity of crosswalk rows, counting a GEM site's nameplate once.

    Outside India, a row with ``capacity_source == "GEM"`` carries its whole
    GEM site's capacity, copied onto every feed name linked to that site. A
    plant the feed renamed (ONS's Jorge Lacerda: 9 names x 857 MW) would
    otherwise count once per name, and every newly linked name would read as
    fleet growth, so those rows count once per (GEM site, capacity).

    NPP rows are summed: their GEM capacity is the sum of the row's own GEM
    units (build_crosswalk's NPP-GIPT stage), so two phases with the same
    nameplate are different capacity (CHHABRA-I PH-1 and PH-2, 500 MW each).
    So are ENTSO-E apportioned shares, HJKS units, Climate TRACE and legacy rows.
    """
    stamped = (
        rows["capacity_source"].eq("GEM")
        & rows["gem_location_id"].notna()
        & rows["source_system"].ne("NPP")
    )
    once = rows[stamped].drop_duplicates(["gem_location_id", "capacity_mw"])
    return float(
        once["capacity_mw"].fillna(0).sum() + rows.loc[~stamped, "capacity_mw"].fillna(0).sum()
    )


def fail(msg: str) -> None:
    print(f"FAIL  {msg}")
    fail.count += 1


fail.count = 0


def ok(msg: str) -> None:
    print(f"ok    {msg}")


def _migrated_decisions(bdec: pd.DataFrame, now: pd.DataFrame, changed: list[str]) -> set[str]:
    """Changed decisions that match a reviewed manifest row exactly (old → new)."""
    def s(v) -> str:
        return v if isinstance(v, str) else ""

    out = set()
    for path in sorted(eia_gem_ids.MIGRATIONS_DIR.glob("*.csv")):
        m = pd.read_csv(path, dtype=str, keep_default_na=False)
        for r in m.to_dict("records"):
            k = f"{r['source_system']}|{r['key']}"
            if k not in changed:
                continue
            was = (s(bdec.at[k, "gem_location_id"]), s(bdec.at[k, "decided_by"]))
            is_ = (s(now.at[k, "gem_location_id"]), s(now.at[k, "decided_by"]))
            if was == (r["old_gem_location_id"], r["old_decided_by"]) and is_ == (
                r["gem_location_id"],
                r["decided_by"],
            ):
                out.add(k)
    return out


def eia_id_gates(xw: pd.DataFrame) -> None:
    """G-EIAID and G-USSTATE: EIA links against the EIA plant code GEM records."""
    try:
        with _make_engine().connect() as conn:
            st = pd.read_sql(
                "SELECT plant_code, string_agg(DISTINCT state, '|' ORDER BY state) AS eia_state "
                "FROM eia_generation_data WHERE plant_code IS NOT NULL GROUP BY 1",
                conn,
            )
    except Exception as e:  # noqa: BLE001 — offline verification of a parquet
        print(f"  (G-EIAID / G-USSTATE skipped: no database for EIA states: {e})")
        return
    states = dict(zip(st["plant_code"].astype(str), st["eia_state"]))
    code_locs = eia_plant_locations(load_snapshot())
    review = eia_gem_ids.load_review()
    eia = xw[xw["source_system"] == "EIA"]

    def person(decided_by) -> bool:
        return isinstance(decided_by, str) and decided_by not in eia_gem_ids.PIPELINE_DECIDERS

    wrong, open_ = [], []
    for r in eia.itertuples(index=False):
        code = str(r.plant_code)
        locs = code_locs.get(code, set())
        t = eia_gem_ids.target(code, locs, states.get(code), review)
        link = r.gem_location_id if isinstance(r.gem_location_id, str) else None
        if t.gem_location_id is not None:
            if link != t.gem_location_id and not person(r.decided_by):
                wrong.append((code, r.plant_name, link, t.gem_location_id))
        elif locs and link not in locs and not person(r.decided_by):
            open_.append((code, r.plant_name, t.reason))
    if wrong:
        fail(
            f"G-EIAID: {len(wrong)} EIA rows link somewhere other than the location GEM "
            f"gives their plant code (code, name, link, GEM): {wrong[:5]}"
        )
    else:
        ok(f"G-EIAID: every EIA link agrees with GEM's confirmed plant codes ({len(eia):,} rows)")
    if open_:
        print(
            f"warn  G-EIAID: {len(open_)} EIA rows disagree with GEM's code but await review "
            f"({eia_gem_ids.REVIEW_FILE.name}), e.g. {open_[:3]}"
        )

    # G-USSTATE (warning for now): a name-made US link must stay in its state.
    named = eia[
        eia["gem_location_id"].notna()
        & eia["matching_method"].isin(["rapidfuzz", "gppd-geo", "legacy"])
    ]
    crossing, decided = [], []
    for r in named.itertuples(index=False):
        a = eia_gem_ids.eia_state_name(states.get(str(r.plant_code)))
        b = eia_gem_ids.gem_state(r.gem_location_id)
        if a and b and a != b:
            item = (str(r.plant_code), r.plant_name, a, b)
            (decided if isinstance(r.decided_by, str) else crossing).append(item)
    if crossing:
        fail(
            f"G-USSTATE: {len(crossing)} pipeline name matches put a US plant in another state "
            f"(code, name, EIA state, GEM state): {crossing[:5]}"
        )
    else:
        ok(f"G-USSTATE: no pipeline name match crosses a US state line ({len(named):,} checked)")
    if decided:
        print(
            f"warn  G-USSTATE: {len(decided)} DECIDED US links cross a state line — review "
            f"(code, name, EIA state, GEM state): {decided}"
        )


_TEXT = "text"
# Column types of the candidate map's temp table; every map column must be here.
MAP_COLUMN_TYPES = {
    **{c: _TEXT for c in UNIT_MAP_COLUMNS},
    "is_coal": "boolean",
    **{c: _TEXT for c in BOUNDARY_COLUMNS},
}


def _with_candidate_map(engine, umap: pd.DataFrame, check):
    """Run check(conn) with this build's map shadowing unit_gem_map, before any swap.

    The new map goes into a temporary table that shadows unit_gem_map for this
    transaction only (pg_temp comes first on the search path), so the
    loader's own view SQL reads it; the transaction is rolled back.
    """
    from sqlalchemy import text as _sql_text

    umap = umap.copy()
    for col in BOUNDARY_COLUMNS:
        if col not in umap:
            umap[col] = None
    cols = list(MAP_COLUMN_TYPES)
    unknown = sorted(set(umap.columns) - set(cols))
    if unknown:
        raise ValueError(f"unit_gem_map columns without a type in MAP_COLUMN_TYPES: {unknown}")
    rows = umap[cols].to_json(orient="records")
    ddl = ", ".join(f"{c} {MAP_COLUMN_TYPES[c]}" for c in cols)
    with engine.connect() as conn:
        conn.execute(_sql_text(f"CREATE TEMP TABLE unit_gem_map ({ddl}) ON COMMIT DROP"))
        conn.execute(
            _sql_text(
                "INSERT INTO pg_temp.unit_gem_map SELECT * FROM json_populate_recordset(NULL::pg_temp.unit_gem_map, :rows)"
            ),
            {"rows": rows},
        )
        try:
            return check(conn)
        finally:
            conn.rollback()


def unit_overlaps(engine, umap: pd.DataFrame) -> str | None:
    """The same-month overlap check (bootstrap_neon_db.unit_overlap_sql) on this build's map, before any swap."""
    import bootstrap_neon_db as boot
    from sqlalchemy import text as _sql_text

    union = boot.gem_unit_rows_sql(engine)
    return _with_candidate_map(engine, umap, lambda conn: conn.execute(_sql_text(boot.unit_overlap_sql(union))).scalar())


# GEM units whose boundary must be in every build that has their source: if
# one is missing, the reviewed list or GEM's conversion data did not reach the
# map (tracker #10). By GEM unit ID, which survives a source renaming a plant.
REQUIRED_BOUNDARIES = {
    "G100000107004": ("EIA", "reviewed"),  # Montour 1
    "G100000105177": ("EIA", "reviewed"),  # Jim Bridger 1
    "G100000109766": ("OCCTO", "gem-year-end"),  # Suzukawa 1
}
# GEM twins at another GEM plant are skipped (logged); more than this many
# means GEM's data or the matching changed.
MAX_TWINS_ELSEWHERE = 5


def conversion_gate(engine, umap: pd.DataFrame, units: pd.DataFrame) -> None:
    """G-CONVERSION: converted units split by month, each source row-month counted once.

    A failure stops the load of the rebuilt crosswalk for every source. A
    missing GEM-year boundary usually means gem_units was loaded without the
    conversion columns: run scripts/fetch_gem.py --force-detail first.

    The map checks (required units, stale decisions, unresolved boundaries,
    twins) are data checks. The SQL checks (no unit-month twice, no coal
    against the map or OCCTO's label) are invariants of the view SQL: they
    cannot fail on data with a correct builder, and catch a builder regression.
    """
    import bootstrap_neon_db as boot
    from sqlalchemy import text as _sql_text

    from src.conversion_boundaries import load_decisions, stale_decisions

    if "boundary_source" not in umap:
        fail("G-CONVERSION: the map has no conversion boundaries (built before src/conversion_boundaries.py?)")
        return
    before = fail.count
    present = set(umap["source_system"])
    if "conversion_to_id" not in units or units["conversion_to_id"].isna().all():
        fail("G-CONVERSION: gem_units has no conversion data; run scripts/fetch_gem.py --force-detail")
    got = {r.gem_unit_id: r.boundary_source for r in umap[umap["boundary_source"].notna()].itertuples(index=False)}
    for unit, (source, how) in REQUIRED_BOUNDARIES.items():
        if source in present and got.get(unit) != how:
            fail(f"G-CONVERSION: {source} {unit} should have a {how} boundary, has {got.get(unit)}")
    stale = stale_decisions(umap, load_decisions())
    if stale:
        fail(f"G-CONVERSION: conversion_boundaries.csv names units the map lacks: {_listed(stale)}")
    unresolved = umap[umap["boundary_source"] == "unresolved"]
    if len(unresolved):
        fail(
            f"G-CONVERSION: {len(unresolved)} reviewed months without a GEM twin at the same plant or an "
            f"other_fuel: {_listed((unresolved['plant_key'] + ' ' + unresolved['unit_key']).tolist())}"
        )
    elsewhere = umap[umap["boundary_source"] == "twin-elsewhere"]
    if len(elsewhere) > MAX_TWINS_ELSEWHERE:
        fail(f"G-CONVERSION: {len(elsewhere)} GEM conversion twins at another GEM plant or not in gem_units")
    elif len(elsewhere):
        print(
            f"warn  G-CONVERSION: {len(elsewhere)} GEM twins at another GEM plant or not in gem_units, boundary "
            f"not applied: {_listed((elsewhere['plant_key'] + ' ' + elsewhere['unit_key']).tolist())}"
        )
    where = dict(zip(units["gem_unit_id"], units["gem_location_id"]))
    twins = umap[umap["converted_gem_unit_id"].notna()]
    apart = twins[twins["converted_gem_unit_id"].map(where) != twins["gem_location_id"]]
    if len(apart):
        fail(f"G-CONVERSION: {len(apart)} conversion twins not at their unit's GEM plant: {apart['plant_key'].head(5).tolist()}")

    union = boot.gem_unit_rows_sql(engine)
    month = "to_char(v.month AT TIME ZONE 'UTC', 'YYYY-MM')"
    checks = {
        "duplicates": f"SELECT count(*) FROM (SELECT 1 FROM ({union}) v WHERE v.source_system IN ('EIA', 'OCCTO') "
        "GROUP BY v.source_system, v.plant_key, v.unit_key, v.month HAVING count(*) > 1) d",
        # Coal where the map says not: after the last coal month, or a listed non-coal month.
        "coal_against_map": f"SELECT count(*) FROM ({union}) v JOIN unit_gem_map m USING (source_system, plant_key, unit_key) "
        "WHERE v.source_system IN ('EIA', 'OCCTO') AND v.is_coal "
        f"AND m.boundary_source IN ({', '.join(repr(str(s)) for s in ACTIVE)}) "
        f"AND (m.coal_until_month IS NULL OR {month} > m.coal_until_month "
        f"OR position({month} IN COALESCE(m.noncoal_months, '')) > 0)",
    }
    if "FROM mv_occto_unit_monthly" in union:
        # OCCTO labels every row: a row it labels other than coal never counts as coal.
        checks["occto_label"] = (
            f"SELECT count(*) FROM ({union}) v JOIN mv_occto_unit_monthly u "
            "ON v.source_system = 'OCCTO' AND u.plant = v.plant_key AND u.unit = v.unit_key AND u.month = v.month "
            "WHERE v.is_coal AND u.fuel_type <> 'coal'"
        )
    res = _with_candidate_map(engine, umap, lambda conn: {k: conn.execute(_sql_text(q)).scalar() for k, q in checks.items()})
    if res["duplicates"]:
        fail(f"G-CONVERSION: {res['duplicates']} source unit-months appear twice in gem_unit_monthly")
    if res["coal_against_map"]:
        fail(f"G-CONVERSION: {res['coal_against_map']} unit-months count as coal after their boundary or in a non-coal month")
    if res.get("occto_label"):
        fail(f"G-CONVERSION: {res['occto_label']} OCCTO unit-months labelled other than coal count as coal")
    if fail.count == before:
        counts = umap["boundary_source"].value_counts().to_dict()
        ok(f"G-CONVERSION: boundaries {counts}; each EIA/OCCTO unit-month once, no coal against the map or the label")


def _listed(labels: list[str], limit: int = 40) -> str:
    more = f" … and {len(labels) - limit} more" if len(labels) > limit else ""
    return ", ".join(labels[:limit]) + more


def no_fuel_gate(engine, eia: pd.DataFrame) -> None:
    """G-UNITMAP: every US generator in the map has a Form 860 technology, or a written reason.

    A generator without an eia_generator_info row has no fuel, and the map
    used to count that as "not coal": 46 retired coal units lost 93.6 TWh
    that way (tracker issue #55). Now a missing fuel fails, unless

    * the generator's generation starts after the loaded register's year
      (commissioned since; recurs until the next Form 860 is loaded): warn;
    * it is listed in eia_no_fuel_exceptions.csv: skipped, and printed.

    A failure here stops the load of the rebuilt crosswalk for EVERY source
    (the weekly job verifies before its one load step). The fix is to reload
    the register (bootstrap_neon_db.py --generator-info-only) or, for a
    generator Form 860 really lacks, to add it to the exceptions file.
    """
    from sqlalchemy import text as _sql_text

    with engine.connect() as conn:
        has_edition = conn.execute(
            _sql_text(
                "SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' "
                "AND table_name = 'eia_generator_info' AND column_name = 'source_edition'"
            )
        ).scalar()
        if not has_edition:
            fail(
                "G-UNITMAP: eia_generator_info has no source_edition column: it was loaded before the "
                "multi-edition register. Reload it: bootstrap_neon_db.py --generator-info-only"
            )
            return
        edition = conn.execute(_sql_text("SELECT MAX(source_edition) FROM eia_generator_info")).scalar()
        first = pd.read_sql(
            _sql_text(
                "SELECT plant_code::text AS plant_key, generator_id AS unit_key, MIN(month)::date AS first_month "
                "FROM mv_eia_unit_monthly GROUP BY 1, 2"
            ),
            conn,
        )
    if edition is None:
        fail("G-UNITMAP: eia_generator_info is empty; load it: bootstrap_neon_db.py --generator-info-only")
        return
    year_end = pd.Timestamp(year=int(edition), month=12, day=31).date()
    first_month = {
        (p, u): pd.Timestamp(m).date() for p, u, m in zip(first["plant_key"], first["unit_key"], first["first_month"])
    }
    found = eia_unit_map.no_fuel_findings(eia, first_month, eia_unit_map.load_no_fuel_exceptions(), year_end)
    if found.failing:
        fail(
            f"G-UNITMAP: {len(found.failing)} US generators with generation by {year_end} have no Form 860 "
            f"technology and would count as not coal: {_listed(found.failing)}. Reload the register "
            f"(bootstrap_neon_db.py --generator-info-only) or list them in {eia_unit_map.NO_FUEL_EXCEPTIONS_FILE.name}"
        )
    if found.new:
        print(
            f"warn  G-UNITMAP: {len(found.new)} US generators started after the Form 860 {edition} register "
            f"and have no technology yet (not coal until the next edition is loaded): {_listed(found.new)}"
        )
    if found.skipped:
        print(
            f"warn  G-UNITMAP: {len(found.skipped)} US generators without a Form 860 row are skipped by "
            f"{eia_unit_map.NO_FUEL_EXCEPTIONS_FILE.name} (no fuel, not coal): {_listed(found.skipped)}"
        )
    if found.stale:
        print(
            f"warn  G-UNITMAP: {len(found.stale)} rows of {eia_unit_map.NO_FUEL_EXCEPTIONS_FILE.name} have a "
            f"technology by now and can be removed: {_listed(found.stale)}"
        )
    if not found.failing:
        ok(
            "G-UNITMAP: every US generator in the map has a Form 860 technology or a listed reason "
            f"(register through {year_end})"
        )


def unit_map_gate(xw: pd.DataFrame, units: pd.DataFrame) -> None:
    """G-UNITMAP: unit_gem_map (every source but India), when the build wrote it."""
    if not UNIT_MAP_FILE.exists():
        print(f"warn  G-UNITMAP: {UNIT_MAP_FILE.name} not built (database without ETL migration 023?)")
        return
    umap = pd.read_parquet(UNIT_MAP_FILE)
    before = fail.count
    key = ["source_system", "plant_key", "unit_key"]
    dups = int(umap.duplicated(key).sum())
    if dups:
        fail(f"G-UNITMAP: {dups} source units mapped twice")
    where = dict(zip(units["gem_unit_id"], units["gem_location_id"]))
    matched = umap[umap["gem_unit_ids"].notna()]
    each = matched.assign(unit=matched["gem_unit_ids"].str.split()).explode("unit")
    unknown = each[~each["unit"].isin(where)]
    if len(unknown):
        fail(f"G-UNITMAP: {len(unknown)} GEM units not in gem_units: {unknown['unit'].head(5).tolist()}")
    moved = each[each["unit"].map(where).fillna(each["gem_location_id"]) != each["gem_location_id"]]
    if len(moved):
        fail(f"G-UNITMAP: {len(moved)} units sit at another GEM location than gem_units says")
    lone = matched[matched["gem_unit_id"].notna() & (matched["gem_unit_id"] != matched["gem_unit_ids"])]
    if len(lone):
        fail(f"G-UNITMAP: {len(lone)} rows whose gem_unit_id is not their only gem_unit_ids entry")
    for system in ("NPP", "ONS", "CHILE", "OE", "OCCTO", "ENTSOE"):
        rows = umap[(umap["source_system"] == system) & umap["is_coal"].astype(bool)]
        if len(rows):
            placed = rows[rows["map_source"] != "crosswalk-plant"]
            print(
                f"ok    G-UNITMAP: {system} {len(placed)} coal rows on GEM units, "
                f"{len(rows) - len(placed)} at plant level"
            )
    from sqlalchemy import text as _sql_text

    engine = _make_engine()
    conversion_gate(engine, umap, units)
    clash = unit_overlaps(engine, umap)
    if clash:
        print(
            f"warn  G-UNITMAP: {clash.count(',') + 1} GEM units reported under two source names in one month "
            f"(a mid-month rename, or the source reporting twice; check the source): {clash[:300]}"
        )
    eia = umap[umap["source_system"] == "EIA"]
    if eia.empty:
        # The US rows need eia_generator_key() (ETL migration 023); without it
        # the build skips them on purpose and the other sources still load.
        if eia_unit_map.has_key_function(engine):
            fail("G-UNITMAP: no US rows although the database has eia_generator_key() (migration 023)")
        else:
            print("warn  G-UNITMAP: no US rows (database without ETL migration 023); US coverage not checked")
        if fail.count == before:
            ok(f"G-UNITMAP: {len(umap):,} rows (no US rows)")
        return
    no_fuel_gate(engine, eia)
    with engine.connect() as conn:
        gen = pd.read_sql(
            _sql_text(
                "SELECT e.plant_code::text AS plant_key, e.generator_id AS unit_key, SUM(e.net_generation_mwh) AS g "
                "FROM mv_eia_unit_monthly e JOIN eia_generator_info i "
                "ON i.plant_code = e.plant_code AND i.generator_id = e.generator_id "
                "WHERE i.technology = ANY(:coal) "
                "AND e.month >= CURRENT_DATE - INTERVAL '24 months' GROUP BY 1, 2"
            ),
            conn,
            params={"coal": sorted(eia_unit_map.COAL_TECHNOLOGIES)},
        )
    # An empty join means the register is missing or not keyed like the
    # generation rows (loaded before migration 023); 0/0 would pass as NaN.
    if gen["g"].sum() <= 0:
        fail(
            "G-UNITMAP: no US coal generation (24 months) joins mv_eia_unit_monthly to "
            "eia_generator_info; is the register loaded and keyed with eia_generator_key()?"
        )
        return
    on = gen.merge(eia, on=["plant_key", "unit_key"])
    unit_share = on.loc[on["gem_unit_id"].notna(), "g"].sum() / gen["g"].sum()
    placed_share = on["g"].sum() / gen["g"].sum()
    if unit_share < 0.99:
        fail(f"G-UNITMAP: only {unit_share:.1%} of US coal generation (24 months) is matched to a GEM unit")
    link = xw[xw["source_system"] == "EIA"].set_index("plant_code")["gem_location_id"]
    apart = matched[
        (matched["source_system"] == "EIA")
        & matched["plant_key"].map(link).notna()
        & (matched["plant_key"].map(link) != matched["gem_location_id"])
    ]
    if len(apart):
        print(
            f"warn  G-UNITMAP: {len(apart)} US generators sit at another GEM site than their plant's "
            f"crosswalk link (review): {sorted(set(apart['plant_key']))[:10]}"
        )
    if fail.count == before:
        ok(
            f"G-UNITMAP: {len(umap):,} rows; US coal (24 months) {unit_share:.1%} matched to a GEM unit, "
            f"{placed_share:.1%} placed on a GEM plant (unit or fallback)"
        )


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--baseline", type=Path, default=None)
    ap.add_argument(
        "--expect-gppd-migration",
        action="store_true",
        help="One-off GPPD purge run: assert zero GPPD provenance remains and "
        "relax the coverage/churn gates that the intentional migration trips",
    )
    args = ap.parse_args()

    xw = pd.read_parquet(OUTPUT_FILE)

    if args.baseline:
        base = pd.read_parquet(args.baseline)
    else:
        raw = subprocess.run(
            [
                "git",
                "-C",
                str(REPO),
                "show",
                "HEAD:data/crosswalks/unified_plant_crosswalk.parquet",
            ],
            capture_output=True,
            check=True,
        ).stdout
        with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp:
            tmp.write(raw)
            tmp.flush()
            base = pd.read_parquet(tmp.name)

    entsoe = xw[xw["source_system"] == "ENTSOE"]

    # Area -> country for every ENTSO-E plant, from the live name->area pull
    # embedded in the parquet is not stored; re-derive from ref validation
    # instead: a matched ref must exist in the unit's own country's slice of
    # its reference DB. Country is derived from the plant's area via the DB
    # at build time, so here we validate ref-side only: the ref name must be
    # unique to ONE country, and where resolvable it must match for the
    # KNOWN_BAD rows (gate 1) and for all rows (gate 2, ref-existence form).
    # GEM reference from the gem_* tables (GEM's API); parquet cache if no DB.
    try:
        gem_tables = gemref.load_tables(_make_engine())
    except Exception as e:  # noqa: BLE001 — offline verification of a parquet
        print(f"  (gem tables from parquet cache: {e})")
        gem_tables = gemref.load_tables()
    gem_locs = gem_tables["locations"]
    gem_countries: dict[str, set] = {}
    for L in gem_locs.itertuples():
        for nm in (
            L.name,
            getattr(L, "name_other", None),
            getattr(L, "name_local", None),
        ):
            if isinstance(nm, str) and nm:
                gem_countries.setdefault(nm, set()).add(L.country)
    gppd = pd.read_csv(GPPD_CSV, usecols=["name", "country"], low_memory=False)
    gppd_countries: dict[str, set] = (
        gppd.dropna().groupby("name")["country"].agg(set).to_dict()
    )

    # ------------------------------------------------------------------ 1
    bad = entsoe[entsoe["plant_name"].isin(KNOWN_BAD) & entsoe["latitude"].notna()]
    # Cross-border refs the audit identified:
    bad_refs = {
        "Embrets3",
        "Ede power station",
        "Maritsa 3 power station",
        "Torgau Solar Power Plant",
    }
    relapsed = bad[bad["ref_matched_name"].isin(bad_refs)]
    n_unmatched_bad = int(
        (entsoe["plant_name"].isin(KNOWN_BAD) & entsoe["latitude"].isna()).sum()
    )
    if len(relapsed):
        fail(
            f"gate1: {len(relapsed)} known-bad rows re-matched their wrong ref: "
            f"{relapsed[['plant_name', 'ref_matched_name']].to_dict('records')}"
        )
    else:
        ok(
            f"gate1: none of the 8 known-bad rows re-matched a wrong-country ref "
            f"({len(bad)} re-matched in-country, {n_unmatched_bad} unmatched)"
        )

    # ------------------------------------------------------------------ 2
    # Every matched ENTSO-E ref must exist in exactly the country set that
    # includes... we cannot see the unit's area here, but the builder now
    # restricts candidates per country, so a violation would mean the ref
    # name doesn't exist in ANY country slice used — detect refs that exist
    # in neither reference at all (dangling), and refs whose country set has
    # no overlap with mapped ENTSO-E countries.
    valid_countries = {c["gem"] for c in ENTSOE_AREA_COUNTRIES.values()}
    valid_iso = {c["gppd"] for c in ENTSOE_AREA_COUNTRIES.values()}
    # Frozen legacy rows keep a reference name from an older GEM release; their
    # GEM link is validated by gate 6b instead.
    matched = entsoe[
        entsoe["ref_matched_name"].notna()
        & ~entsoe["matching_method"].isin(HUMAN_METHODS)
    ]
    dangling = []
    out_of_region = []
    for _, r in matched.iterrows():
        name = r["ref_matched_name"]
        cset = (
            gem_countries.get(name)
            if r["ref_source"] == "GEM"
            else gppd_countries.get(name)
        )
        if not cset:
            dangling.append((r["plant_name"], r["ref_source"], name))
        elif r["ref_source"] == "GEM" and not (cset & valid_countries):
            out_of_region.append((r["plant_name"], name, sorted(cset)))
        elif r["ref_source"] == "GPPD" and not (cset & valid_iso):
            out_of_region.append((r["plant_name"], name, sorted(cset)))
    if dangling:
        fail(
            f"gate2: {len(dangling)} matched refs not found in their reference DB: {dangling[:5]}"
        )
    else:
        ok(
            f"gate2: all {len(matched)} matched ENTSO-E refs resolve in their reference DB"
        )
    if out_of_region:
        fail(
            f"gate2b: {len(out_of_region)} refs outside the ENTSO-E country set: {out_of_region[:5]}"
        )
    else:
        ok("gate2b: no matched ref lies outside the ENTSO-E country set")

    # ------------------------------------------------------------------ 3
    cap = entsoe[entsoe["capacity_mw"].notna() & entsoe["ref_matched_name"].notna()]
    site_key = (
        cap["gem_location_id"].where(
            cap["gem_location_id"].notna(),
            cap["ref_source"].astype(str) + "|" + cap["ref_matched_name"].astype(str),
        )
        if "gem_location_id" in cap.columns
        else cap["ref_source"].astype(str) + "|" + cap["ref_matched_name"].astype(str)
    )
    per_site = cap.groupby(site_key)["capacity_mw"].sum()
    max_site = per_site.max()
    if max_site > 6000:
        fail(f"gate3: a single site sums to {max_site:,.0f} MW — division regressed?")
    else:
        ok(f"gate3: largest per-site capacity sum {max_site:,.0f} MW (≤ 6,000)")
    # Capacity is OPERATING-units-only (load_gem status filter) — Europe's
    # operating coal fleet is ~90-100 GW and ENTSO-E's reporting subset lands
    # below that. The failure modes guarded: site-per-unit stamping (416 GW
    # pre-fix) above, and a broken status filter / empty capacities below.
    total = cap["capacity_mw"].sum()
    if not (40_000 <= total <= 120_000):
        fail(
            f"gate3b: ENTSO-E fleet capacity {total:,.0f} MW outside 40-120 GW "
            "operating-only band (416 GW = pre-fix inflation)"
        )
    else:
        ok(
            f"gate3b: ENTSO-E fleet capacity {total:,.0f} MW plausible (was 416 GW pre-fix)"
        )

    # ------------------------------------------------------------------ 4
    npp = xw[xw["source_system"] == "NPP"]
    # npp fuel isn't stored in the parquet; spot-check the audit's exemplars.
    # Non-THERMAL plants must carry NO coal metadata anywhere (fuel-aware
    # suppression — GANDHI SAGAR PSP's bogus coal marker was the motivating
    # bug). NIGRI TPP (THERMAL, GPPD-matched — GPPD has no coal-type field)
    # proves suppression does NOT fire on thermal plants: its GPPD nameplate
    # must survive.
    for name, cols, should_have in [
        ("GANDHI SAGAR PSP", ["coal_type", "combustion_tech", "capacity_mw"], False),
        ("KUDANKULAM", ["coal_type", "combustion_tech", "capacity_mw"], False),
        ("NIGRI TPP", ["capacity_mw"], True),
    ]:
        if name == "NIGRI TPP" and args.expect_gppd_migration:
            # NIGRI's nameplate WAS the GPPD figure; the purge legitimately
            # opens it for review. Exemplar retires with GPPD itself.
            ok("gate4: NIGRI TPP exemplar skipped (GPPD purge run)")
            continue
        row = npp[npp["plant_name"] == name]
        if row.empty:
            continue
        has = bool(row.iloc[0][cols].notna().any())
        if has != should_have:
            fail(f"gate4: {name}: {cols} present={has}, expected {should_have}")
        else:
            ok(f"gate4: {name} enrichment correct (present={has})")

    # ------------------------------------------------------------------ 4b
    # OCCTO capacity comes from HJKS rated outputs (code-keyed). The two
    # audit exemplars that read >100% CF from GEM's coal-slice capacity:
    occto = xw[xw["source_system"] == "OCCTO"]
    for name, expected_mw in [
        ("防府バイオマス発電所", 112.0),  # Hofu Biomass — was 36 (GEM), CF 219%
        ("宇部興産発電所", 361.0),  # UBE — two registrations summed
    ]:
        row = occto[occto["plant_name"] == name]
        if row.empty:
            fail(f"gate4b: {name} missing from crosswalk")
            continue
        got = row.iloc[0]["capacity_mw"]
        if pd.isna(got) or abs(float(got) - expected_mw) > 1.0:
            fail(f"gate4b: {name} capacity {got} MW, expected ~{expected_mw}")
        else:
            ok(f"gate4b: {name} capacity {float(got):,.0f} MW (HJKS)")

    # ------------------------------------------------------------------ 5
    # Coverage is compared as a COUNT of coordinated plants, not a share: a
    # source that gained many new (as yet unmatched) plants since the baseline
    # would otherwise fail on a falling percentage while losing nothing.
    for src in sorted(set(base["source_system"]) & set(xw["source_system"])):
        bsub = base[base["source_system"] == src]
        nsub = xw[xw["source_system"] == src]
        # Baseline count over plants still present in the source only.
        still = bsub[bsub["plant_name"].isin(nsub["plant_name"])]
        b_n, n_n = (
            int(still["latitude"].notna().sum()),
            int(nsub["latitude"].notna().sum()),
        )
        lost = set(bsub.loc[bsub["latitude"].notna(), "plant_name"]) - set(
            nsub.loc[nsub["latitude"].notna(), "plant_name"]
        )
        # Plants that left the SOURCE (e.g. mojibake identities merged away) are
        # not losses of ours.
        lost -= set(bsub["plant_name"]) - set(nsub["plant_name"])
        # Wrong name matches the state veto removed lose their (wrong) coordinates.
        vetoed = set(
            nsub.loc[
                nsub["note"].astype(str).str.contains("GEM site in another state"),
                "plant_name",
            ]
        ) & lost
        if vetoed:
            ok(f"gate5: {src}: {len(vetoed)} cross-state name matches vetoed (back to review)")
        lost -= vetoed
        b_n -= len(vetoed)
        if n_n < b_n or lost:
            if args.expect_gppd_migration:
                ok(
                    f"gate5: {src} coordinated plants {n_n} < baseline {b_n} — "
                    f"expected: the GPPD purge opens unconfirmable rows ({len(lost)} lost)"
                )
            else:
                fail(
                    f"gate5: {src} coordinated plants {n_n} < baseline {b_n} ({len(lost)} lost: {sorted(lost)[:3]})"
                )
        else:
            ok(
                f"gate5: {src} coordinated plants {n_n} (baseline {b_n}); {nsub['latitude'].notna().mean():.1%} of {len(nsub)} rows"
            )

    # ------------------------------------------------------------------ 7  displayed values vs baseline
    # Coordinates, capacity, coal type and technology are what the dashboard
    # shows. Compare against the baseline per source with explicit tolerances:
    # capacity fleet totals within 3% (ENTSO-E re-weights per unit every
    # build; totals must hold; see fleet_capacity_mw for how a site with
    # several feed names counts), and no more than 2% of a source's rows changing
    # coal_type / combustion_tech / coordinates.
    bk = (
        base["source_system"].astype(str)
        + "|"
        + base["plant_code"]
        .where(base["plant_code"].notna(), base["plant_name"])
        .astype(str)
    )
    bb = base.assign(_k=bk).drop_duplicates("_k").set_index("_k")
    nk = (
        xw["source_system"].astype(str)
        + "|"
        + xw["plant_code"].where(xw["plant_code"].notna(), xw["plant_name"]).astype(str)
    )
    nn = xw.assign(_k=nk).drop_duplicates("_k").set_index("_k")
    common = bb.index.intersection(nn.index)
    # Rows GEM's EIA plant code moved to another location (or linked for the
    # first time) change coordinates, capacity and coal type by design; G-EIAID
    # checks where they went. The tolerances below apply to every other row.
    def _s(v) -> str:
        return v if isinstance(v, str) else ""

    relinked = {
        k
        for k in common
        if _s(bb.at[k, "gem_location_id"]) != _s(nn.at[k, "gem_location_id"])
        and (
            nn.at[k, "matching_method"] == eia_gem_ids.METHOD
            or _s(nn.at[k, "decided_by"]).startswith("gem-eia-id")
        )
    }
    if relinked:
        ok(f"gate7: {len(relinked)} rows relinked by GEM's EIA plant code are checked by G-EIAID instead")
    common = common.difference(relinked)
    for src in sorted(set(base["source_system"]) & set(xw["source_system"])):
        idx = [k for k in common if k.startswith(f"{src}|")]
        if not idx:
            continue
        b, n = bb.loc[idx], nn.loc[idx]
        if "capacity_source" not in base.columns:
            fail(f"gate7: {src} fleet capacity not compared: baseline predates capacity_source")
        else:
            bcap, ncap = fleet_capacity_mw(b), fleet_capacity_mw(n)
            if bcap > 0 and abs(ncap - bcap) > 0.03 * bcap:
                (ok if args.expect_gppd_migration else fail)(
                    f"gate7: {src} fleet capacity {ncap:,.0f} MW vs baseline {bcap:,.0f} MW (>3%)"
                )
            else:
                ok(f"gate7: {src} fleet capacity {ncap:,.0f} MW (baseline {bcap:,.0f})")
        changed = 0
        for col in ("coal_type", "combustion_tech"):
            changed += int(
                (
                    ~(
                        (b[col].isna() & n[col].isna())
                        | (b[col].astype(str) == n[col].astype(str))
                    )
                ).sum()
            )
        moved = int(
            (
                ((b["latitude"] - n["latitude"]).abs() > 1e-4)
                | ((b["longitude"] - n["longitude"]).abs() > 1e-4)
            )
            .fillna(False)
            .sum()
        )
        if changed + moved > max(3, 0.02 * len(idx)):
            (ok if args.expect_gppd_migration else fail)(
                f"gate7: {src}: {changed} coal-type/tech changes and {moved} moved coordinates among {len(idx)} common rows (>2%)"
            )
        else:
            ok(
                f"gate7: {src}: {changed} attribute changes, {moved} moved coordinates among {len(idx)} rows"
            )

    # ------------------------------------------------------------------ 6  GEM identity
    key = (
        xw["source_system"].astype(str)
        + "|"
        + xw["plant_code"].where(xw["plant_code"].notna(), xw["plant_name"]).astype(str)
    )
    dup = key[key.duplicated()]
    if len(dup):
        fail(
            f"gate6a: {len(dup)} duplicate natural keys (dashboard joins fan out): {dup.head(5).tolist()}"
        )
    else:
        ok(
            f"gate6a: {len(xw):,} rows, one per (source_system, COALESCE(plant_code, plant_name))"
        )

    linked = xw[xw["gem_location_id"].notna()]
    unknown = linked[~linked["gem_location_id"].isin(gem_locs.index)]
    if len(unknown):
        fail(
            f"gate6b: {len(unknown)} rows link to a gem_location_id absent from gem_locations: "
            f"{unknown['gem_location_id'].head(5).tolist()}"
        )
    else:
        ok(f"gate6b: all {len(linked):,} GEM links resolve in gem_locations")

    gem_country_of = gem_locs["country"].to_dict()
    lc = linked[linked["source_country"].notna()]
    cross = lc[
        (lc["gem_location_id"].map(gem_country_of) != lc["source_country"])
        & lc["override_reason"].isna()
    ]
    if len(cross):
        fail(
            f"gate6c: {len(cross)} cross-country links without override_reason: "
            f"{cross[['plant_name', 'source_country', 'gem_location_id']].head(5).to_dict('records')}"
        )
    else:
        ok(
            f"gate6c: no cross-country GEM link without an override reason ({len(lc):,} checked)"
        )

    human = xw[xw["matching_method"].isin(HUMAN_METHODS)]
    orphan_manual = human[human["decided_by"].isna()]
    if len(orphan_manual):
        fail(f"gate6d: {len(orphan_manual)} manual/legacy rows without decided_by")
    else:
        ok(f"gate6d: all {len(human):,} human-decided rows carry decided_by")

    both = xw[xw["gem_location_id"].notna() & (xw["not_in_gem"] == True)]  # noqa: E712
    if len(both):
        fail(f"gate6e: {len(both)} rows both linked and not_in_gem")
    else:
        ok("gate6e: no row is both linked and not_in_gem")

    # Decisions must survive the rebuild: every decided row in the baseline
    # keeps its link columns byte-for-byte.
    if "decided_by" in base.columns:
        bkey = (
            base["source_system"].astype(str)
            + "|"
            + base["plant_code"]
            .where(base["plant_code"].notna(), base["plant_name"])
            .astype(str)
        )
        bdec = (
            base[base["decided_by"].notna()]
            .assign(_k=bkey[base["decided_by"].notna()])
            .set_index("_k")
        )
        now = xw.assign(_k=key).set_index("_k")
        lost = [k for k in bdec.index if k not in now.index]
        changed = [
            k
            for k in bdec.index
            if k in now.index
            and (
                str(now.at[k, "gem_location_id"]) != str(bdec.at[k, "gem_location_id"])
                or bool(now.at[k, "not_in_gem"]) != bool(bdec.at[k, "not_in_gem"])
            )
        ]
        if args.expect_gppd_migration and changed:
            # the purge deliberately supersedes legacy-pipeline pseudo-decisions
            # with durable gppd-migration links (null → link only); anything
            # else is still a failure.
            allowed = [
                k
                for k in changed
                if str(bdec.at[k, "decided_by"]) == "legacy-pipeline"
                and pd.isna(bdec.at[k, "gem_location_id"])
                and pd.notna(now.at[k, "gem_location_id"])
                and pd.notna(now.at[k, "decided_by"])
            ]
            if allowed:
                ok(
                    f"gate6f: {len(allowed)} legacy rows superseded by the GPPD migration (null → link)"
                )
            changed = [k for k in changed if k not in set(allowed)]
        migrated = _migrated_decisions(bdec, now, changed)
        if migrated:
            ok(f"gate6f: {len(migrated)} decisions changed exactly as a reviewed manifest lists")
        changed = [k for k in changed if k not in migrated]
        if lost or changed:
            fail(
                f"gate6f: decisions not preserved — {len(lost)} rows gone, {len(changed)} links changed: {(lost + changed)[:5]}"
            )
        else:
            ok(f"gate6f: all {len(bdec):,} prior decisions preserved")
    else:
        ok("gate6f: baseline predates decisions (nothing to preserve)")

    eia_id_gates(xw)

    # G-LIVE: no PIPELINE link may point at a location whose GCPT units are all
    # cancelled/shelved (paper projects sharing coords/names with real plants —
    # the Itaqui/Jänschwalde/Vuosaari trap). Human decisions are exempt: a
    # person may deliberately link one.
    units_t = gem_tables["units"]
    gcpt = units_t[units_t["tracker"] == "GCPT"]
    # dead = the location HAS coal-tracker units and ALL of them are
    # cancelled/shelved (a paper coal project). Locations with no GCPT units
    # at all are simply non-coal sites — legitimate link targets for the
    # non-coal rows the feeds carry (GIPT spans all trackers).
    dead_locs = set(gcpt["gem_location_id"]) - set(
        gcpt[~gcpt["status"].astype(str).str.lower().isin(["cancelled", "shelved"])][
            "gem_location_id"
        ]
    )
    # GEM-code links are exempt, like human ones: GEM itself places the plant
    # (a gas plant beside a cancelled coal unit, e.g. Lansing REO Town).
    pipe_linked = xw[
        xw["gem_location_id"].notna()
        & ~xw["matching_method"].isin(HUMAN_METHODS | {eia_gem_ids.METHOD})
    ]
    dead_linked = pipe_linked[pipe_linked["gem_location_id"].isin(dead_locs)]
    if len(dead_linked):
        fail(
            f"G-LIVE: {len(dead_linked)} pipeline links point at all-cancelled/shelved GEM sites: "
            f"{dead_linked[['source_system', 'plant_name', 'gem_location_id']].head(5).to_dict('records')}"
        )
    else:
        ok(f"G-LIVE: no pipeline link points at a paper-only GEM site ({len(pipe_linked):,} checked)")

    if args.expect_gppd_migration:
        leftover = xw[(xw["ref_source"] == "GPPD") | (xw["capacity_source"] == "GPPD")]
        if len(leftover):
            fail(
                f"gppd-purge: {len(leftover)} rows still carry GPPD provenance: "
                f"{leftover[['source_system', 'plant_name']].head(5).to_dict('records')}"
            )
        else:
            ok("gppd-purge: zero rows with GPPD provenance remain")

    # ── CT gates (Climate TRACE lane, 2026-09) ───────────────────────────────
    ct = xw[xw["source_system"] == "CT"]
    if len(ct):
        # G-CT1: exactly one row per distinct CT coal plant in the matview
        from sqlalchemy import text as _sql_text

        with _make_engine().connect() as conn:
            mv_n = conn.execute(
                _sql_text(
                    "SELECT COUNT(DISTINCT climatetrace_id) FROM mv_climatetrace_coal_monthly"
                )
            ).scalar()
        if len(ct) != mv_n:
            fail(
                f"G-CT1: {len(ct):,} CT rows vs {mv_n:,} distinct CT coal plants in the matview"
            )
        else:
            ok(f"G-CT1: CT row count matches the matview ({mv_n:,})")

        # G-CT2: the mechanical name+geo tier must not silently collapse
        n_a = int((ct["matching_method"] == "ct-name-geo").sum())
        if n_a < 2300:
            fail(
                f"G-CT2: only {n_a:,} ct-name-geo links (floor 2,300 — measured 2,498 at design time)"
            )
        else:
            ok(f"G-CT2: {n_a:,} ct-name-geo links (floor 2,300)")

        # G-CT7: the Climate TRACE GEM-id tier must not silently collapse
        # (an id-format change on either side of its join gives 0 links)
        n_c = int((ct["matching_method"] == "ct-gem-id").sum())
        if n_c < 100:
            fail(f"G-CT7: only {n_c:,} ct-gem-id links (floor 100 — measured 142 on staging, 2026-11-22)")
        else:
            ok(f"G-CT7: {n_c:,} ct-gem-id links (floor 100)")

        # G-CT4: source_country must be 100% present, or gate6c and the
        # xw_guard country check both go silently vacuous for CT
        n_null = int(ct["source_country"].isna().sum())
        if n_null:
            fail(
                f"G-CT4: {n_null} CT rows with NULL source_country — gate6c cannot see them"
            )
        else:
            ok(f"G-CT4: all {len(ct):,} CT rows carry source_country")

        # G-CT6: capacity always CT's own (never GEM's — co-fired plants)
        bad_cap = ct[ct["capacity_mw"].notna() & (ct["capacity_source"] != "CT")]
        if len(bad_cap):
            fail(f"G-CT6: {len(bad_cap)} CT rows with capacity_source != 'CT'")
        else:
            ok("G-CT6: all CT capacities are CT-sourced")

    # G-NPPMAP: India's unit-grain GEM identity (the NPP rows of unit_gem_map)
    npp_rows = (
        pd.read_parquet(UNIT_MAP_FILE).query("source_system == 'NPP'") if UNIT_MAP_FILE.exists() else pd.DataFrame()
    )
    if len(npp_rows):
        umap = npp_rows.rename(columns={"plant_key": "plant", "unit_key": "unit"})
        before = fail.count
        dups = int(umap.duplicated(["plant", "unit"]).sum())
        if dups:
            fail(f"G-NPPMAP: {dups} duplicate (plant, unit) rows")
        bad = sorted(set(umap["gem_location_id"]) - set(gem_locs.index))
        if bad:
            fail(f"G-NPPMAP: {len(bad)} GEM ids not in gem_locations: {bad[:5]}")
        # the DGR plants the crosswalk cannot link: split across GEM sites
        # (BARH STPS since the 2022 rename, ANPARA TPS incl. Anpara-D), and
        # DURGAPUR STEEL TPS, whose reported units all sit on one site while
        # the GIPT file also lists a stray unit 4 at Durgapur DVC
        expected_sites = {"BARH STPS": 2, "ANPARA TPS": 2, "DURGAPUR STEEL TPS": 1}
        for plant, n in expected_sites.items():
            got = umap.loc[umap["plant"] == plant, "gem_location_id"].nunique()
            if got != n:
                fail(f"G-NPPMAP: {plant} maps to {got} GEM site(s), expected {n}")
        from sqlalchemy import text as _sql_text

        with _make_engine().connect() as conn:
            gen = pd.read_sql(
                _sql_text(
                    "SELECT plant, unit, SUM(generation_mwh) AS g FROM mv_npp_unit_monthly "
                    "WHERE fuel_type = 'THERMAL' AND month >= CURRENT_DATE - INTERVAL '24 months' "
                    "GROUP BY 1, 2"
                ),
                conn,
            )
        share = gen.merge(umap, on=["plant", "unit"], how="inner")["g"].sum() / gen["g"].sum()
        if share < 0.97:
            fail(f"G-NPPMAP: only {share:.1%} of India THERMAL generation (24 months) is mapped to GEM")
        elif fail.count == before:
            ok(
                f"G-NPPMAP: {len(umap):,} unit rows, {share:.1%} of India THERMAL generation mapped; "
                "Barh/Anpara/Durgapur Steel placed on their GEM sites"
            )
    else:
        fail(f"G-NPPMAP: no NPP rows in {UNIT_MAP_FILE.name} — the build did not write them")

    unit_map_gate(xw, gem_tables["units"])

    print(
        f"\n{'ALL GATES PASSED' if fail.count == 0 else f'{fail.count} GATE(S) FAILED'}"
    )
    return 1 if fail.count else 0


if __name__ == "__main__":
    sys.exit(main())
