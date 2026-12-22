"""Recompute last season's league pages with worker/scoring.py and compare with league_pages/*.csv.

Fixture: worker/tests/fixtures/stats_post_2025.csv is nflverse stats_player_week_2025.csv,
POST rows only, trimmed to the columns scoring needs.

Players are matched by `player_name` + team, as the notebook did. That's legacy and lives
only in this test: the app matches on nflverse `player_id`.
"""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from scoring import side_for_position_group, score_game

REPO = Path(__file__).resolve().parents[2]
FIXTURES = Path(__file__).resolve().parent / "fixtures"
ROUNDS = {19: "Wild Card", 20: "Divisional", 21: "Championship", 22: "Super Bowl"}
ROUND_COLS = list(ROUNDS.values())


def read_csv(path: Path) -> list[dict[str, str]]:
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


@pytest.fixture(scope="module")
def weekly() -> list[dict[str, str]]:
    return read_csv(FIXTURES / "stats_post_2025.csv")


@pytest.fixture(scope="module")
def positions() -> dict[tuple[str, str], str]:
    out: dict[tuple[str, str], str] = {}
    for r in read_csv(REPO / "data" / "stats_player_reg_2025.csv"):
        out.setdefault((r["player_name"], r["recent_team"]), r["position_group"])
    return out


@pytest.fixture(scope="module")
def rosters() -> dict[str, list[str]]:
    rows = read_csv(REPO / "data" / "rosters_25.csv")
    managers = [c for c in rows[0] if c != "Round"]
    return {m: [r[m] for r in rows if r[m]] for m in managers}


# Players who missed a playoff game their team played. The notebook listed a player's games
# in order and padded only SEA/DEN (the bye teams), so these players' later points landed one
# round column early on last year's pages. Totals were unaffected. The app places points by
# week, which is correct, so for these players (and only these) it differs from the 2025 pages.
NOTEBOOK_SHIFTED_PLAYERS = {
    ("Abe", "C.Gardner-Johnson"),
    ("Abe", "T.Ferguson"),
    ("Gins", "K.Williams"),
    ("Crum", "H.Landry"),
    ("Scott", "C.Lewis"),
}


def player_rounds(name: str, team: str, position_group: str, weekly, *, notebook_placement: bool) -> dict[str, float]:
    """Points per round plus Total for one rostered player.

    notebook_placement=False puts each game in its own week's column (the app's behavior).
    notebook_placement=True reproduces the notebook's column-filling, to compare with 2025 pages.
    """
    side = side_for_position_group(position_group)
    games = sorted((r for r in weekly if r["player_name"] == name and r["team"] == team), key=lambda r: int(r["week"]))
    points = [score_game(g, side) for g in games]
    if notebook_placement:
        cols = list(points)
        if len(cols) < 4:
            if games and games[0]["team"] in ("SEA", "DEN"):
                cols = [0.0, *cols]
            cols += [0.0] * (4 - len(cols))
        out = dict(zip(ROUND_COLS, cols))
    else:
        out = {col: 0.0 for col in ROUND_COLS}
        for g, pts in zip(games, points):
            out[ROUNDS[int(g["week"])]] = pts
    total = 0
    for pts in points:
        total += pts
    out["Total"] = round(total, 2)
    return out


def build_team_page(roster, weekly, positions, *, notebook_placement: bool = True) -> dict[str, dict]:
    page: dict[str, dict] = {}
    sums = {k: {c: 0.0 for c in [*ROUND_COLS, "Total"]} for k in ("Offense", "Defense", "Total")}
    for entry in roster:
        name, team = entry.split(", ")
        pg = positions[(name, team)]
        pts = player_rounds(name, team, pg, weekly, notebook_placement=notebook_placement)
        page[name] = {"Team": team, "Position": pg, **pts}
        side_row = "Offense" if side_for_position_group(pg) == "OFF" else "Defense"
        for c in pts:
            sums[side_row][c] += pts[c]
            sums["Total"][c] += pts[c]
    for k, v in sums.items():
        page[k] = {c: round(x, 2) for c, x in v.items()}
    return page


def assert_close(actual: float, expected: str, what: str) -> None:
    assert actual == pytest.approx(float(expected), abs=1e-9), f"{what}: got {actual}, expected {expected}"


def test_every_manager_page_matches(rosters, weekly, positions):
    for manager, roster in rosters.items():
        expected = read_csv(REPO / "league_pages" / f"{manager}_page.csv")
        page = build_team_page(roster, weekly, positions)
        assert len(expected) == len(page), manager
        for row in expected:
            got = page[row["Player"]]
            for col in [*ROUND_COLS, "Total"]:
                assert_close(got[col], row[col], f"{manager} / {row['Player']} / {col}")


def test_week_placement_differs_only_for_known_notebook_shifts(rosters, weekly, positions):
    differing = set()
    for manager, roster in rosters.items():
        expected = {r["Player"]: r for r in read_csv(REPO / "league_pages" / f"{manager}_page.csv")}
        page = build_team_page(roster, weekly, positions, notebook_placement=False)
        for entry in roster:
            name = entry.split(", ")[0]
            assert_close(page[name]["Total"], expected[name]["Total"], f"{manager} / {name} / Total")
            if any(abs(page[name][c] - float(expected[name][c])) > 1e-9 for c in ROUND_COLS):
                differing.add((manager, name))
    assert differing == NOTEBOOK_SHIFTED_PLAYERS


@pytest.mark.parametrize("page_file, row_key", [
    ("league_page.csv", "Total"),
    ("offense_page.csv", "Offense"),
    ("defense_page.csv", "Defense"),
])
def test_league_pages_match(rosters, weekly, positions, page_file, row_key):
    # The league CSVs spell the column "Champtionship" (sic).
    expected = read_csv(REPO / "league_pages" / page_file)
    for row in expected:
        got = build_team_page(rosters[row["Team"]], weekly, positions)[row_key]
        for col in [*ROUND_COLS, "Total"]:
            csv_col = "Champtionship" if col == "Championship" else col
            assert_close(got[col], row[csv_col], f"{page_file} / {row['Team']} / {col}")
