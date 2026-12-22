-- Scoring rules (display copy of worker/scoring.py; test_rules_seed.py keeps them in sync)
-- and the standings views the frontend reads.

insert into public.scoring_rules (side, stat, label, points, per, sort_order) values
  ('OFF', 'passing_yards', 'Passing yards', 1, 25, 1),
  ('OFF', 'passing_tds', 'Passing TD', 4, 1, 2),
  ('OFF', 'passing_interceptions', 'Interception thrown', -2, 1, 3),
  ('OFF', 'sacks_suffered', 'Sack taken', -0.5, 1, 4),
  ('OFF', 'sack_fumbles_lost', 'Fumble lost (sack)', -2, 1, 5),
  ('OFF', 'passing_2pt_conversions', '2-pt conversion (pass)', 2, 1, 6),
  ('OFF', 'rushing_yards', 'Rushing yards', 1, 10, 7),
  ('OFF', 'rushing_tds', 'Rushing TD', 6, 1, 8),
  ('OFF', 'rushing_fumbles_lost', 'Fumble lost (rush)', -2, 1, 9),
  ('OFF', 'rushing_2pt_conversions', '2-pt conversion (rush)', 2, 1, 10),
  ('OFF', 'receptions', 'Reception', 0.5, 1, 11),
  ('OFF', 'receiving_yards', 'Receiving yards', 1, 10, 12),
  ('OFF', 'receiving_tds', 'Receiving TD', 6, 1, 13),
  ('OFF', 'receiving_fumbles_lost', 'Fumble lost (reception)', -2, 1, 14),
  ('OFF', 'receiving_2pt_conversions', '2-pt conversion (rec)', 2, 1, 15),
  ('OFF', 'special_teams_tds', 'Special-teams TD', 15, 1, 16),
  ('OFF', 'punt_return_yards', 'Punt return yards', 1, 20, 17),
  ('OFF', 'kickoff_return_yards', 'Kick return yards', 1, 20, 18),
  ('DEF', 'def_tackles_solo', 'Solo tackle', 1, 1, 1),
  ('DEF', 'def_tackle_assists', 'Assisted tackle', 0.5, 1, 2),
  ('DEF', 'def_tackles_for_loss', 'Tackle for loss', 2, 1, 3),
  ('DEF', 'def_fumbles_forced', 'Forced fumble', 5, 1, 4),
  ('DEF', 'def_sacks', 'Sack', 4, 1, 5),
  ('DEF', 'def_interceptions', 'Interception', 7, 1, 6),
  ('DEF', 'def_pass_defended', 'Pass defended', 3, 1, 7),
  ('DEF', 'def_tds', 'Defensive TD', 6, 1, 8),
  ('DEF', 'def_safeties', 'Safety', 2, 1, 9),
  ('DEF', 'fumble_recovery_opp', 'Opponent fumble recovered', 3, 1, 10),
  ('DEF', 'fumble_recovery_tds', 'Fumble recovery TD', 6, 1, 11),
  ('DEF', 'special_teams_tds', 'Special-teams TD', 15, 1, 12),
  ('DEF', 'punt_return_yards', 'Punt return yards', 1, 20, 13),
  ('DEF', 'kickoff_return_yards', 'Kick return yards', 1, 20, 14);

-- One row per drafted player: points per playoff round. Points are placed by the game's week,
-- so a bye or a missed game shows 0 in its own column (this replaces the notebook's
-- SEA/DEN padding, which misplaced points for players who sat out a game).
-- security_invoker: the caller's RLS applies, so members only see their own league.
create view public.v_roster_points with (security_invoker = true) as
select
  d.league_id,
  dp.member_id,
  d.phase,
  dp.overall,
  p.id   as player_id,
  p.full_name,
  p.short_name,
  p.team,
  p.position,
  p.position_group,
  p.side,
  p.headshot_url,
  coalesce(sum(s.points) filter (where s.week = 19), 0) as wild_card,
  coalesce(sum(s.points) filter (where s.week = 20), 0) as divisional,
  coalesce(sum(s.points) filter (where s.week = 21), 0) as conference,
  coalesce(sum(s.points) filter (where s.week = 22), 0) as super_bowl,
  coalesce(sum(s.points), 0)                            as total,
  (t.eliminated_after_week is not null)                 as eliminated,
  exists (
    select 1 from public.games g
    where g.season = p.season and g.status = 'in_progress' and p.team in (g.home_team, g.away_team)
  ) as playing_now,
  max(s.updated_at) as stats_updated_at
from public.draft_picks dp
join public.drafts d   on d.id = dp.draft_id
join public.players p  on p.id = dp.player_id
left join public.nfl_teams t on t.season = p.season and t.abbr = p.team
left join public.player_game_stats s on s.player_id = p.id
where dp.player_id is not null
group by d.league_id, dp.member_id, d.phase, dp.overall, p.id, t.eliminated_after_week;

-- One row per manager: same numbers as last season's league_page.csv, plus OFF/DEF splits
-- (the offense/defense pages).
create view public.v_standings with (security_invoker = true) as
select
  m.league_id,
  m.id as member_id,
  m.display_name,
  m.team_name,
  coalesce(sum(r.wild_card), 0)  as wild_card,
  coalesce(sum(r.divisional), 0) as divisional,
  coalesce(sum(r.conference), 0) as conference,
  coalesce(sum(r.super_bowl), 0) as super_bowl,
  coalesce(sum(r.total), 0)      as total,
  count(r.player_id) filter (where not r.eliminated) as players_remaining,

  coalesce(sum(r.wild_card)  filter (where r.side = 'OFF'), 0) as off_wild_card,
  coalesce(sum(r.divisional) filter (where r.side = 'OFF'), 0) as off_divisional,
  coalesce(sum(r.conference) filter (where r.side = 'OFF'), 0) as off_conference,
  coalesce(sum(r.super_bowl) filter (where r.side = 'OFF'), 0) as off_super_bowl,
  coalesce(sum(r.total)      filter (where r.side = 'OFF'), 0) as off_total,
  count(r.player_id) filter (where r.side = 'OFF' and not r.eliminated) as off_players_remaining,

  coalesce(sum(r.wild_card)  filter (where r.side = 'DEF'), 0) as def_wild_card,
  coalesce(sum(r.divisional) filter (where r.side = 'DEF'), 0) as def_divisional,
  coalesce(sum(r.conference) filter (where r.side = 'DEF'), 0) as def_conference,
  coalesce(sum(r.super_bowl) filter (where r.side = 'DEF'), 0) as def_super_bowl,
  coalesce(sum(r.total)      filter (where r.side = 'DEF'), 0) as def_total,
  count(r.player_id) filter (where r.side = 'DEF' and not r.eliminated) as def_players_remaining,

  bool_or(r.playing_now) as has_player_playing_now,
  max(r.stats_updated_at) as stats_updated_at
from public.members m
left join public.v_roster_points r on r.member_id = m.id
group by m.league_id, m.id;

revoke all on public.v_roster_points, public.v_standings from anon;
grant select on public.v_roster_points, public.v_standings to authenticated;
