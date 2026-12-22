# CLAUDE.md — Playoff League App

Context for Claude Code. Read this before making changes.

## What this is

A private fantasy football league for the **NFL playoffs**, run by Ethan for a group of 8 friends
(Abe, Gins, Jo, Ethan, Crum, Scott, Blake, Dave). Before the playoffs start, each manager drafts
real NFL players from playoff teams: **~12 offensive players and ~15 defensive (IDP) players**,
27 rounds in total. Players score fantasy points across the four playoff rounds (Wild Card,
Divisional, Conference Championship, Super Bowl). There are no lineups, benches or waivers: every
drafted player counts until his team is eliminated.

## Current state (last season, 2025–26 playoffs)

Everything is a **batch pipeline plus a static site**. Nothing is live, and there is no draft tool.
The draft was held offline and typed into a CSV.

**Data flow**
1. `.github/workflows/run-notebook.yml` runs on a cron schedule (twice a day) or by hand.
   It runs `playground.ipynb` with papermill.
2. The notebook downloads nflverse CSVs (`games.csv` for the schedule and results,
   `stats_player_week_<season>.csv` for weekly player stats), keeps `season_type == 'POST'`,
   scores every rostered player per round, and writes `league_pages/*.csv`:
   - `league_page.csv`, `offense_page.csv`, `defense_page.csv`: standings by round, plus players remaining
   - `<Manager>_page.csv`: each manager's roster with points per round
3. The workflow commits the outputs to `main`. `deploy-pages.yml` runs after it, copies
   `league_pages/` into `index/` and deploys `index/` to **GitHub Pages**.
4. `index/*.html` are hand-written static pages, one per manager plus league, offense and
   defense pages. Each fetches the CSVs in the browser and renders sortable tables (the CSV
   parser and sort are hand-rolled JS; `styles.css` is shared).

**Other files**
- `data/rosters_25.csv`: the draft results. Columns are `Round,<Manager1>,...,<Manager8>`, one
  row per draft round, and each cell is `"F.Lastname, TEAM"` (nflverse `player_name` + team abbreviation).
- `data/stats_player_reg_2025.csv`: regular-season stats, used only to look up each player's `position_group`.
- `web/main.py` + `web/create_table.sql`: an earlier, **separate and half-finished** pipeline that writes
  scored stats to a Supabase Postgres table (`player_stats_<season>`) over PostgREST. It isn't wired
  into the site. It also has a broken duplicate `except` block at the end of `main()`.
- `wrangler.jsonc`: Cloudflare config that serves `index/` as static assets (an alternative to Pages that was tried).
- `README.md`: describes the project and still mentions Supabase as if it were part of the live flow.

**Known quirks and tech debt**
- Season-specific values are hardcoded: the `2025` file names, `week >= 19` for playoff weeks,
  and in `get_player_fantasy_points` a hack that adds a leading `0.0` for **SEA and DEN** (last
  season's bye teams) so round columns line up. A real round mapping should replace this.
- Players are matched by `player_name` + team string, which is fragile with duplicate abbreviations
  and players who changed teams. Use nflverse/GSIS `player_id` in new work.
- Scoring logic lives in two places, and they **disagree**: the notebook's `calculate_def_points`
  adds special-teams TDs and return yards for defenders, and `web/main.py` doesn't. **The notebook is the
  version the league actually used.**
- Column header typo `Champtionship` in the league CSVs (the HTML may rely on it).
- `web/secrets.txt` is tracked in git. Never commit secrets. Use env vars, GitHub Actions secrets or
  Cloudflare secrets, and keep a `.gitignore`.

## Scoring rules (source of truth: `playground.ipynb`, `calculate_off_points` / `calculate_def_points`)

**Offense (QB/RB/WR/TE)**
| Stat | Points |
|---|---|
| Passing yards | 1 per 25 |
| Passing TD | +4 |
| Interception thrown | -2 |
| Sack taken | -0.5 |
| Fumble lost (sack, rush, or reception) | -2 |
| 2-pt conversion (pass, rush, rec) | +2 |
| Rushing / receiving yards | 1 per 10 |
| Rushing / receiving TD | +6 |
| Reception | +0.5 |
| Special-teams TD | +15 |
| Punt / kick return yards | 1 per 20 |

**Defense (DL/LB/DB)**
| Stat | Points |
|---|---|
| Solo tackle | +1 |
| Assisted tackle | +0.5 |
| Tackle for loss | +2 |
| Forced fumble | +5 |
| Sack | +4 |
| Interception | +7 |
| Pass defended | +3 |
| Defensive TD | +6 |
| Safety | +2 |
| Opponent fumble recovered | +3 |
| Fumble recovery TD | +6 |
| Special-teams TD | +15 |
| Punt / kick return yards | 1 per 20 |

Kickers and team defenses are not used. Any change to scoring must be confirmed with Ethan, and
the live and final scoring must use **one shared implementation**.

## Where we're going (desired end state)

Turn this into a **private web app just for Ethan and his friends** that runs the whole league:

1. **Remote draft room.** All 8 managers join from their own devices, see the draft order, whose turn it
   is, a pick timer and the available player pool (playoff-team players only, filterable by
   offense/defense and position), and see every pick in real time. Roster limits (~12 offense / ~15
   defense) are enforced. The commissioner (Ethan) can pause, undo a pick or make a pick for someone.
   The draft is actually 2 drafts. First is the defense draft, each team will select 15 defensive players. Immediately after the defense draft is the offense draft, each team will draft 12 offense players. Each draft is snake format and draft order gets reversed for the offense draft (e.g. If David had pick 2 in the defense draft, he will have pick 7 in the offense draft).
2. **Live scoring.** During games, player stats and fantasy points update every minute or so, not just
   after the game. Standings, per-manager pages and per-round breakdowns update without a page
   refresh. Once official stats are posted after a game, they replace the live numbers.
3. **Private.** Only league members can see or use it, with simple auth (magic link or similar) for about 8
   people. It isn't public and doesn't need to scale.

**Timeline:** the draft has to happen before Wild Card weekend (mid-January 2027), so the draft room is
the first deadline. Live scoring has to work by the first Wild Card game.

## Architecture notes (direction, not final; plan before building)

- The current GitHub Actions cron + commit + redeploy loop **can't** do live updates (cron runs at most
  every ~5 min, starts late, and redeploys on every update). Don't build live scoring on it.
- **Live data source:** nflverse publishes stats after games, not during them. Live scoring needs an
  in-game feed. ESPN's public scoreboard/summary JSON is free but undocumented and can change;
  a paid API is the fallback. Keep the source behind an adapter interface so it can be swapped out.
- **Likely stack, using pieces we already have:** Supabase (Postgres + Auth + Realtime) for league
  state, draft picks and live stats; a scheduled poller (a Cloudflare Worker cron or a similar small
  service) that only runs during game windows; a frontend that subscribes to changes. Open to
  alternatives. Explain trade-offs before committing to one.
- Pull the scoring logic out of the notebook into a plain module with unit tests (use last season's
  `league_pages/*.csv` as fixtures; the new code should reproduce those numbers).
- Keep last season's pipeline working until the new app replaces it.

## How to work in this repo

- Use plan mode for anything substantial, and propose a plan before writing code. Build and ship the
  draft room and live scoring as separate milestones.
- Ethan is a backend engineer (Go/Java, distributed systems, AWS/K8s) and is comfortable with Python.
  Skip basic explanations, but explain frontend and hosting choices.
- Keep it simple and cheap: 8 users, a few weeks of use per year. Free tiers are preferred.
- Don't delete or rewrite historical data in `data/` or `league_pages/`.
- No secrets in code or git. Ask before changing scoring rules, league rules or anything managers can see.
