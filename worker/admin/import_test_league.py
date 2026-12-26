"""Load last season (2025) into Supabase as a test league, then check the standings views
against league_pages/*.csv.

    worker/.venv/Scripts/python worker/admin/import_test_league.py            # (re)import + verify
    worker/.venv/Scripts/python worker/admin/import_test_league.py --verify   # verify only
    worker/.venv/Scripts/python worker/admin/import_test_league.py --delete   # remove it

Everything it creates is season 2025 or belongs to the league named "2025 Test League", so
re-running replaces it cleanly. Member usernames are prefixed `t25_` so a real manager's
sign-up never links to this league.

Roster entries are "F.Lastname, TEAM" strings (nflverse player_name + team). They're resolved to
nflverse player_ids here, once; from then on everything keys on player_id. All 216 resolve
uniquely (see worker/tests/test_scoring_2025.py for the scoring check on the same data).
"""

from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scoring import STAT_COLUMNS, score_game, side_for_position_group  # noqa: E402
from supa import REPO_ROOT, Supabase  # noqa: E402

SEASON = 2025
LEAGUE_NAME = "2025 Test League"
PREFIX = "t25_"
DEF_ROUNDS, OFF_ROUNDS = 15, 12
FIXTURES = REPO_ROOT / "worker" / "tests" / "fixtures"
ROUND_COLS = {"wild_card": "Wild Card", "divisional": "Divisional", "conference": "Championship", "super_bowl": "Super Bowl"}


def read_csv(path: Path) -> list[dict[str, str]]:
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def num(v: str) -> float:
    return float(v) if v not in ("", None) else 0.0


# ---------------------------------------------------------------------------------------------

def delete_existing(sb: Supabase) -> None:
    for lg in sb.select("leagues", select="id", name=f"eq.{LEAGUE_NAME}", season=f"eq.{SEASON}"):
        sb.delete("leagues", id=f"eq.{lg['id']}")  # cascades members, drafts, draft_picks
    sb.delete("players", season=f"eq.{SEASON}")  # cascades player_game_stats
    sb.delete("games", season=f"eq.{SEASON}")
    sb.delete("nfl_teams", season=f"eq.{SEASON}")


def load_rosters() -> tuple[list[str], dict[str, list[tuple[int, dict]]]]:
    """manager -> [(draft round 1..27, nflverse regular-season row)]"""
    by_key: dict[tuple[str, str], list[dict]] = {}
    for r in read_csv(REPO_ROOT / "data" / "stats_player_reg_2025.csv"):
        by_key.setdefault((r["player_name"], r["recent_team"]), []).append(r)

    rows = read_csv(REPO_ROOT / "data" / "rosters_25.csv")
    managers = [c for c in rows[0] if c != "Round"]
    rosters: dict[str, list[tuple[int, dict]]] = {m: [] for m in managers}
    for row in rows:
        rnd = int(row["Round"])
        for m in managers:
            name, team = row[m].split(", ")
            matches = {r["player_id"]: r for r in by_key.get((name, team), [])}
            if len(matches) != 1:
                raise SystemExit(f"{m} round {rnd}: {row[m]!r} matched {len(matches)} nflverse players")
            player = next(iter(matches.values()))
            expected_side = "DEF" if rnd <= DEF_ROUNDS else "OFF"
            if side_for_position_group(player["position_group"]) != expected_side:
                raise SystemExit(f"{m} round {rnd}: {row[m]} is {player['position_group']}, expected {expected_side}")
            rosters[m].append((rnd, player))
    return managers, rosters


def snake(rounds: int, order: list[str]):
    """Yield (overall, round, pick_in_round, manager)."""
    n = len(order)
    for r in range(1, rounds + 1):
        seq = order if r % 2 == 1 else order[::-1]
        for i, m in enumerate(seq, 1):
            yield (r - 1) * n + i, r, i, m


def import_league(sb: Supabase) -> str:
    managers, rosters = load_rosters()
    games = read_csv(FIXTURES / "games_post_2025.csv")
    weekly = read_csv(FIXTURES / "stats_post_2025.csv")

    # NFL teams: every playoff team; the loser of each game is eliminated that week.
    teams = sorted({g["away_team"] for g in games} | {g["home_team"] for g in games})
    eliminated: dict[str, int] = {}
    for g in games:
        res = num(g["result"])  # home score - away score
        if res > 0:
            eliminated[g["away_team"]] = int(g["week"])
        elif res < 0:
            eliminated[g["home_team"]] = int(g["week"])
    sb.insert("nfl_teams", [
        {"season": SEASON, "abbr": t, "name": t, "in_playoffs": True, "eliminated_after_week": eliminated.get(t)}
        for t in teams
    ], returning=False)

    # Players: only the 216 drafted ones.
    drafted = {p["player_id"]: p for roster in rosters.values() for _, p in roster}
    inserted = sb.insert("players", [
        {
            "season": SEASON,
            "gsis_id": p["player_id"],
            "full_name": p["player_display_name"],
            "short_name": p["player_name"],
            "team": p["recent_team"],
            "position": p["position"],
            "position_group": p["position_group"],
            "side": side_for_position_group(p["position_group"]),
            "headshot_url": p.get("headshot_url") or None,
        }
        for p in drafted.values()
    ])
    pid = {r["gsis_id"]: r["id"] for r in inserted}
    side_of = {r["id"]: r["side"] for r in inserted}

    # Games (all final) and per-game stats from nflverse.
    sb.insert("games", [
        {
            "id": g["game_id"],
            "season": SEASON,
            "week": int(g["week"]),
            "espn_event_id": g["espn"] or None,
            "away_team": g["away_team"],
            "home_team": g["home_team"],
            "kickoff": f"{g['gameday']}T{g['gametime']}:00-05:00",  # nflverse times are ET (EST in Jan/Feb)
            "status": "final",
            "away_score": int(num(g["away_score"])),
            "home_score": int(num(g["home_score"])),
            "final_source": "nflverse",
        }
        for g in games
    ], returning=False)
    stat_rows = []
    for r in weekly:
        player_id = pid.get(r["player_id"])
        if player_id is None:
            continue
        side = side_of[player_id]
        stat_rows.append({
            "player_id": player_id,
            "game_id": r["game_id"],
            "week": int(r["week"]),
            "stats": {c: num(r[c]) for c in STAT_COLUMNS},
            "points": score_game(r, side),
            "source": "nflverse",
        })
    sb.insert("player_game_stats", stat_rows, returning=False)

    # League, managers, and both drafts as completed picks.
    league = sb.insert("leagues", [{"name": LEAGUE_NAME, "season": SEASON, "status": "complete"}])[0]
    members = sb.insert("members", [
        {
            "league_id": league["id"],
            "username": PREFIX + m.lower(),
            "display_name": m,
            "team_name": m,
            "draft_slot": slot,
            "is_commissioner": m == "Ethan",
        }
        for slot, m in enumerate(managers, 1)
    ])
    member_id = {r["display_name"]: r["id"] for r in members}
    drafts = sb.insert("drafts", [
        {"league_id": league["id"], "phase": "DEF", "rounds": DEF_ROUNDS, "status": "complete"},
        {"league_id": league["id"], "phase": "OFF", "rounds": OFF_ROUNDS, "status": "complete"},
    ])
    draft_id = {d["phase"]: d["id"] for d in drafts}
    pick_by = {(m, rnd): pid[p["player_id"]] for m, roster in rosters.items() for rnd, p in roster}
    picks = []
    for phase, rounds, order, offset in (
        ("DEF", DEF_ROUNDS, managers, 0),
        ("OFF", OFF_ROUNDS, managers[::-1], DEF_ROUNDS),  # OFF draft uses the reversed order
    ):
        for overall, rnd, pick_in_round, m in snake(rounds, order):
            picks.append({
                "draft_id": draft_id[phase],
                "overall": overall,
                "round": rnd,
                "pick_in_round": pick_in_round,
                "member_id": member_id[m],
                "player_id": pick_by[(m, rnd + offset)],
                "status": "made",
            })
    sb.insert("draft_picks", picks, returning=False)

    print(f"imported: {len(teams)} teams, {len(pid)} players, {len(games)} games, "
          f"{len(stat_rows)} stat rows, {len(members)} members, {len(picks)} picks")
    return league["id"]


# ---------------------------------------------------------------------------------------------

def verify(sb: Supabase) -> bool:
    sys.path.insert(0, str(REPO_ROOT / "worker" / "tests"))
    from test_scoring_2025 import NOTEBOOK_SHIFTED_PLAYERS

    leagues = sb.select("leagues", select="id", name=f"eq.{LEAGUE_NAME}", season=f"eq.{SEASON}")
    if not leagues:
        print("no test league found")
        return False
    league_id = leagues[0]["id"]
    standings = {r["display_name"]: r for r in sb.select("v_standings", select="*", league_id=f"eq.{league_id}")}
    roster_pts = sb.select("v_roster_points", select="*", league_id=f"eq.{league_id}")
    members = {r["id"]: r["display_name"] for r in sb.select("members", select="id,display_name", league_id=f"eq.{league_id}")}
    problems: list[str] = []

    def close(a, b) -> bool:
        return abs(float(a) - float(b)) < 1e-9

    # Per player, against each manager's page. Only the known notebook-shifted players may
    # differ per round; their totals must still match.
    db_players: dict[tuple[str, str], dict] = {(members[r["member_id"]], r["short_name"]): r for r in roster_pts}
    shift_adjust: dict[tuple[str, str], dict[str, float]] = {}  # (manager, side) -> round col -> db - csv
    for manager in standings:
        for row in read_csv(REPO_ROOT / "league_pages" / f"{manager}_page.csv"):
            if row["Player"] in ("Offense", "Defense", "Total"):
                continue
            db = db_players.get((manager, row["Player"]))
            if db is None:
                problems.append(f"{manager}: {row['Player']} missing from v_roster_points")
                continue
            if not close(db["total"], row["Total"]):
                problems.append(f"{manager} / {row['Player']}: total {db['total']} != {row['Total']}")
            diffs = {k: float(db[k]) - float(row[v]) for k, v in ROUND_COLS.items() if not close(db[k], row[v])}
            if diffs:
                if (manager, row["Player"]) not in NOTEBOOK_SHIFTED_PLAYERS:
                    problems.append(f"{manager} / {row['Player']}: unexpected per-round diff {diffs}")
                adj = shift_adjust.setdefault((manager, db["side"]), {})
                for k, d in diffs.items():
                    adj[k] = adj.get(k, 0) + d

    # Standings, against the league / offense / defense pages ("Champtionship" sic).
    for page, prefix, sides in (("league_page.csv", "", ("OFF", "DEF")),
                                ("offense_page.csv", "off_", ("OFF",)),
                                ("defense_page.csv", "def_", ("DEF",))):
        for row in read_csv(REPO_ROOT / "league_pages" / page):
            s = standings[row["Team"]]
            checks = {"total": row["Total"], "players_remaining": row["Players Remaining"]}
            for k, v in ROUND_COLS.items():
                csv_val = float(row["Champtionship" if v == "Championship" else v])
                checks[k] = csv_val + sum(shift_adjust.get((row["Team"], sd), {}).get(k, 0) for sd in sides)
            for k, expected in checks.items():
                if not close(s[prefix + k], expected):
                    problems.append(f"{page} / {row['Team']} / {k}: db {s[prefix + k]} != expected {expected}")

    for p in problems:
        print("MISMATCH", p)
    print(f"verify: {len(roster_pts)} rostered players, {len(standings)} managers, "
          f"{len(NOTEBOOK_SHIFTED_PLAYERS)} known notebook round-shifts accounted for -> "
          f"{'OK' if not problems else f'{len(problems)} problems'}")
    return not problems


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--delete", action="store_true", help="remove the test league and all season-2025 data")
    ap.add_argument("--verify", action="store_true", help="only verify the existing import")
    args = ap.parse_args()
    sb = Supabase.from_env()
    if args.delete:
        delete_existing(sb)
        print("deleted")
        return
    if not args.verify:
        delete_existing(sb)
        import_league(sb)
    sys.exit(0 if verify(sb) else 1)


if __name__ == "__main__":
    main()
