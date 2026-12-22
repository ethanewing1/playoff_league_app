"""League scoring rules: the single implementation used for live and final scoring.

Ported from `calculate_off_points` / `calculate_def_points` in playground.ipynb, the
version the league actually used in 2025 (it includes special-teams TDs and return yards
for defenders, which web/main.py left out).

Each rule is `stat * points / per`, applied in the notebook's order, so the floats come
out bit-for-bit identical to the notebook's. Don't reorder the rules or fold `per` into
`points` (e.g. 0.04 instead of 1/25): either one changes the float results.

Changing a rule changes managers' scores. Confirm any change with the commissioner first.
The `scoring_rules` table in supabase/migrations mirrors these tuples; a test keeps the
two in sync.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Mapping

Side = Literal["OFF", "DEF"]

OFFENSE_GROUPS = frozenset({"QB", "RB", "WR", "TE"})
DEFENSE_GROUPS = frozenset({"DL", "LB", "DB"})


@dataclass(frozen=True)
class Rule:
    stat: str  # nflverse stats_player_week column name
    label: str  # shown on the Rules page
    points: float
    per: int = 1


OFFENSE_RULES: tuple[Rule, ...] = (
    # Passing
    Rule("passing_yards", "Passing yards", 1, 25),
    Rule("passing_tds", "Passing TD", 4),
    Rule("passing_interceptions", "Interception thrown", -2),
    Rule("sacks_suffered", "Sack taken", -0.5),
    Rule("sack_fumbles_lost", "Fumble lost (sack)", -2),
    Rule("passing_2pt_conversions", "2-pt conversion (pass)", 2),
    # Rushing
    Rule("rushing_yards", "Rushing yards", 1, 10),
    Rule("rushing_tds", "Rushing TD", 6),
    Rule("rushing_fumbles_lost", "Fumble lost (rush)", -2),
    Rule("rushing_2pt_conversions", "2-pt conversion (rush)", 2),
    # Receiving
    Rule("receptions", "Reception", 0.5),
    Rule("receiving_yards", "Receiving yards", 1, 10),
    Rule("receiving_tds", "Receiving TD", 6),
    Rule("receiving_fumbles_lost", "Fumble lost (reception)", -2),
    Rule("receiving_2pt_conversions", "2-pt conversion (rec)", 2),
    # Special teams
    Rule("special_teams_tds", "Special-teams TD", 15),
    Rule("punt_return_yards", "Punt return yards", 1, 20),
    Rule("kickoff_return_yards", "Kick return yards", 1, 20),
)

DEFENSE_RULES: tuple[Rule, ...] = (
    Rule("def_tackles_solo", "Solo tackle", 1),
    Rule("def_tackle_assists", "Assisted tackle", 0.5),
    Rule("def_tackles_for_loss", "Tackle for loss", 2),
    Rule("def_fumbles_forced", "Forced fumble", 5),
    Rule("def_sacks", "Sack", 4),
    Rule("def_interceptions", "Interception", 7),
    Rule("def_pass_defended", "Pass defended", 3),
    Rule("def_tds", "Defensive TD", 6),
    Rule("def_safeties", "Safety", 2),
    Rule("fumble_recovery_opp", "Opponent fumble recovered", 3),
    Rule("fumble_recovery_tds", "Fumble recovery TD", 6),
    Rule("special_teams_tds", "Special-teams TD", 15),
    Rule("punt_return_yards", "Punt return yards", 1, 20),
    Rule("kickoff_return_yards", "Kick return yards", 1, 20),
)

RULES: dict[Side, tuple[Rule, ...]] = {"OFF": OFFENSE_RULES, "DEF": DEFENSE_RULES}

# Every raw stat column the league scores on, for both sides (order preserved, no duplicates).
STAT_COLUMNS: tuple[str, ...] = tuple(dict.fromkeys(r.stat for rules in RULES.values() for r in rules))


def side_for_position_group(position_group: str | None) -> Side | None:
    """'OFF' for QB/RB/WR/TE, 'DEF' for DL/LB/DB, None for anything the league doesn't use."""
    if position_group in OFFENSE_GROUPS:
        return "OFF"
    if position_group in DEFENSE_GROUPS:
        return "DEF"
    return None


def _num(value: object) -> float:
    """Missing or blank stats count as 0."""
    if value is None or value == "":
        return 0
    return float(value)  # type: ignore[arg-type]


def score(stats: Mapping[str, object], side: Side) -> float:
    """Fantasy points for one player in one game, unrounded."""
    total = 0
    for rule in RULES[side]:
        total += _num(stats.get(rule.stat)) * rule.points / rule.per
    return total


def score_game(stats: Mapping[str, object], side: Side) -> float:
    """Fantasy points for one player in one game, rounded to 2 decimals as the league displays them."""
    return round(score(stats, side), 2)
