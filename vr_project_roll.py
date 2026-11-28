"""
Module: vr_project_roll.py

Projects a recent non-election voter roll onto SPR's verified per-seat totals for an upcoming
state election, so seat demographics can be built before the election-time roll is out.
It:
- Reads a compiled (final) roll, e.g. Sarawak's June 2026 DPI, which has the right voters'
  demographics but not the election-time count
- Takes each DUN's voters_total for the election from the headline results (SPR's figures)
- Within each DUN, rescales the sex x birth year x ethnicity cells to that total, rounding by
  largest remainder so the cells sum to the total exactly
- Adds voters to cells that grow by copying randomly chosen voters from the same cell (with new
  synthetic uids, prefixed PRJ), and drops randomly chosen voters from cells that shrink
- Names seats as the results do, matched on seat code (the roll's title-cased names can differ)
- Writes the projection in the public roll schema, with dm = dm_vr and no pm or saluran,
  because a non-election roll has no polling-day allocation. Every voter therefore counts as
  a regular voter (lake_seat_info.py leaves voter type blank for such rolls)
- Checks that every DUN, and the state, sums to SPR's total

The output is for internal use only, to build seat demographics. It is NOT an anonymised roll.
Do not copy it into lake.electiondata.my/voter_rolls/. Replace it with the real roll once SPR
releases the election-time roll.

Usage:
    uv run python vr_project_roll.py <final roll> <state code> <election> <year>
    uv run python vr_project_roll.py ~/data/spr/voter_roll/final/swk_dpi_2026-06.parquet SWK SE-13 2026

Inputs:
- <final roll>, e.g. ~/data/spr/voter_roll/final/swk_dpi_2026-06.parquet
- PATH_RESULTS_HEADLINE/consol_stats.parquet

Outputs:
- PATH_VR/{code}_se{NN}_{year}.parquet, e.g. swk_se13_2026.parquet (local only, not uploaded)
"""

import os
import sys

import duckdb
import numpy as np
import pandas as pd
from dotenv import load_dotenv

from helper import get_states

load_dotenv()
PATH_VR = os.getenv("PATH_VR")
PATH_RESULTS_HEADLINE = os.getenv("PATH_RESULTS_HEADLINE")

STATE_BY_CODE = dict(zip(get_states(codes=1), get_states(codes=0)))
SEED = 20261128
CELL = ["dun", "ethnicity", "sex", "birth_year"]  # also the nesting order in allocate()
COL_PUBLIC = [
    "uid", "birth_year", "sex", "ethnicity", "ethnicity_is_modelled",
    "state", "parlimen", "dun", "dm_vr", "dm", "pm", "saluran",
]


def seat_code(s):
    """Return the 'N.01' / 'P.192' code from a seat name."""
    return s.str.split(" ").str[0]


def load_targets(state, election):
    """Return SPR's voters_total per DUN, and the latest Parliament seat names, for the state."""
    sf = pd.read_parquet(
        f"{PATH_RESULTS_HEADLINE}consol_stats.parquet",
        columns=["date", "election", "state", "seat", "voters_total"],
    )
    sf = sf[sf.state == state]
    targets = sf[sf.election == election][["seat", "voters_total"]].reset_index(drop=True)
    assert not targets.empty, f"No {election} rows for {state} in consol_stats!"
    assert (targets.voters_total > 0).all(), f"{election} {state} has seats with no voters_total!"
    targets["code"] = seat_code(targets.seat)
    assert not targets.code.duplicated().any(), "Duplicate DUN codes in results!"

    par = sf[sf.seat.str.startswith("P.") & sf.election.str.startswith("GE-")]
    par = par.sort_values("date").drop_duplicates("seat", keep="last")
    par = par.assign(code=seat_code(par.seat)).drop_duplicates("code", keep="last")
    return targets, dict(zip(par.code, par.seat))


def hamilton(df, parent, key):
    """Split each parent group's `target` across its rows in proportion to `n`, by largest remainder.

    Ties on the remainder go to the bigger row, then to the row key, so the result is deterministic.
    """
    quota = df.n * df.target / df.groupby(parent).n.transform("sum")
    df = df.assign(alloc=np.floor(quota).astype(int), frac=quota - np.floor(quota))
    short = df.target - df.groupby(parent).alloc.transform("sum")
    order = df.sort_values([*parent, "frac", "n", *key], ascending=[True] * len(parent) + [False, False] + [True] * len(key))
    rank = order.groupby(parent).cumcount().reindex(df.index)
    return (df.alloc + (rank < short).astype(int)).rename("alloc")


def allocate(cells, totals):
    """Scale each DUN's cell counts to its total, rounding level by level.

    A single largest-remainder pass over thousands of small cells hands the extra voters
    to the biggest cells, which skews the DUN's dominant ethnic group. Allocating
    DUN -> ethnicity -> sex -> birth year instead keeps each level within one voter of exact
    proportion.
    """
    level = totals.rename(columns={"voters_total": "alloc"})
    for depth in range(2, len(CELL) + 1):
        parent, key = CELL[: depth - 1], CELL[depth - 1 : depth]
        df = cells.groupby(CELL[:depth]).n.sum().reset_index()
        df = df.merge(level.rename(columns={"alloc": "target"})[[*parent, "target"]], on=parent, validate="many_to_one")
        df["alloc"] = hamilton(df, parent, key)
        level = df[[*CELL[:depth], "alloc"]]
    return cells.merge(level, on=CELL, validate="one_to_one")[[*CELL, "n", "alloc"]]


def project(path, state_code, election, year):
    """Build the projected roll and return its output path."""
    state = STATE_BY_CODE[state_code]
    targets, par_names = load_targets(state, election)

    vr = duckdb.sql(f"""
        SELECT uid, birth_year, sex, ethnicity,
               CASE WHEN ethnicity_source = 'modelled' THEN 1 ELSE 0 END AS ethnicity_is_modelled,
               state, parlimen, dun, dm_vr
        FROM read_parquet('{path}')
    """).fetchdf()
    assert set(vr.state) == {state}, f"Roll holds states {set(vr.state)}, expected {state}"
    for col in ["uid", "birth_year", "sex", "ethnicity", "parlimen", "dun", "dm_vr"]:
        assert vr[col].notna().all(), f"Roll has nulls in {col}!"

    # name seats as the results do, matched on code
    dun_names = dict(zip(targets.code, targets.seat))
    vr_dun_codes, vr_par_codes = set(seat_code(vr.dun)), set(seat_code(vr.parlimen))
    assert vr_dun_codes == set(dun_names), (
        f"DUN codes differ: roll only {sorted(vr_dun_codes - set(dun_names))}, "
        f"results only {sorted(set(dun_names) - vr_dun_codes)}"
    )
    missing_par = vr_par_codes - set(par_names)
    assert not missing_par, f"Parliament codes not in results: {sorted(missing_par)}"
    renamed = sorted(set(vr.dun) - set(targets.seat)) + sorted(set(vr.parlimen) - set(par_names.values()))
    for old in renamed:
        print(f"  Renaming seat to match results: {old}")
    vr["dun"] = seat_code(vr.dun).map(dun_names)
    vr["parlimen"] = seat_code(vr.parlimen).map(par_names)

    cells = vr.groupby(CELL).size().rename("n").reset_index()
    cells = allocate(cells, targets.rename(columns={"seat": "dun"})[["dun", "voters_total"]])
    cells["delta"] = cells.alloc - cells.n
    assert (cells.delta <= cells.n).all(), "A cell more than doubles; cannot copy without repeats"

    # random order within each cell decides who is copied (cell grows) or dropped (cell shrinks)
    rng = np.random.default_rng(SEED)
    vr = vr.sort_values("uid").reset_index(drop=True)
    vr["draw"] = rng.random(len(vr))
    vr = vr.merge(cells[[*CELL, "delta"]], on=CELL, validate="many_to_one")
    vr["pick"] = vr.groupby(CELL).draw.rank(method="first") - 1
    pick = vr.pick < vr.delta.abs()
    added = vr[pick & (vr.delta > 0)].copy()
    added["uid"] = [f"PRJ{i:07d}" for i in range(1, len(added) + 1)]
    out = pd.concat([vr[~(pick & (vr.delta < 0))], added], ignore_index=True)
    print(f"  Copied {len(added):,} voters, dropped {(pick & (vr.delta < 0)).sum():,}")

    out["dm"] = out.dm_vr
    out["pm"] = pd.Series(pd.NA, index=out.index, dtype="string")
    out["saluran"] = pd.Series(pd.NA, index=out.index, dtype="Int64")
    out = out[COL_PUBLIC].sort_values(["dm", "birth_year", "uid"]).reset_index(drop=True)

    check(out, cells, targets)

    stem = f"{state_code.lower()}_se{election.split('-')[1]}_{year}"
    out_path = f"{PATH_VR}{stem}.parquet"
    out.to_parquet(out_path, index=False, compression="zstd")
    print(f"  Saved {len(out):,} voters -> {out_path}")
    return out_path


def check(out, cells, targets):
    """Raise unless every DUN and cell hits its projected count; report how far shares moved."""
    assert not out.uid.duplicated().any(), "Duplicate uids in projection!"
    got = out.groupby("dun").size()
    want = targets.set_index("seat").voters_total
    bad = got.reindex(want.index) != want
    assert not bad.any(), f"DUN totals off for {list(want.index[bad])}"
    assert len(out) == want.sum(), f"State total {len(out):,} != SPR {want.sum():,}"
    got_cells = out.groupby(CELL).size().rename("got").reset_index()
    cmp = cells.merge(got_cells, on=CELL, how="left").fillna({"got": 0})
    assert (cmp.got == cmp.alloc).all(), "Cell counts differ from allocation!"
    print(f"  Every DUN sums to SPR's total; state total {len(out):,}")

    # largest change in any DUN's share of sex / ethnicity, in percentage points
    before = cells.assign(w=cells.n)
    after = cells.assign(w=cells.alloc)
    def shares(df, dim):
        s = df.groupby(["dun", dim]).w.sum()
        return s / s.groupby("dun").transform("sum")

    for dim in ["sex", "ethnicity"]:
        drift = (shares(after, dim) - shares(before, dim)).abs().max() * 100
        print(f"  Max change in a DUN's {dim} share: {drift:.4f} pp")


if __name__ == "__main__":
    if len(sys.argv) != 5:
        sys.exit(__doc__)
    ROLL, CODE, ELECTION, YEAR = sys.argv[1], sys.argv[2].upper(), sys.argv[3], int(sys.argv[4])
    print(f"\nProjecting {os.path.basename(ROLL)} onto {ELECTION} {STATE_BY_CODE[CODE]} totals")
    project(os.path.expanduser(ROLL), CODE, ELECTION, YEAR)
