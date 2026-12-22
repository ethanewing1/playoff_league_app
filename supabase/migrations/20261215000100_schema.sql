-- Playoff League v2: core schema.
-- Clients only read (RLS: members of a league can read its data). All writes go through
-- SECURITY DEFINER RPCs (draft engine, next migration) or the worker's service-role key.

create type public.side as enum ('OFF', 'DEF');
create type public.league_status as enum ('predraft', 'drafting', 'postdraft', 'complete');
create type public.draft_status as enum ('pending', 'live', 'makeup', 'paused', 'complete');
create type public.pick_status as enum ('pending', 'made', 'missed', 'makeup_made');
create type public.stat_source as enum ('espn', 'nflverse');

-- ---------------------------------------------------------------------------
-- League and managers
-- ---------------------------------------------------------------------------

create table public.leagues (
  id                 uuid primary key default gen_random_uuid(),
  name               text not null,
  season             int  not null,  -- NFL season year, e.g. 2026 for the Jan 2027 playoffs
  status             public.league_status not null default 'predraft',
  draft_at           timestamptz,
  created_at         timestamptz not null default now()
);

create table public.members (
  id              uuid primary key default gen_random_uuid(),
  league_id       uuid not null references public.leagues (id) on delete cascade,
  user_id         uuid references auth.users (id) on delete set null,  -- set on first sign-in
  username        text not null check (username ~ '^[a-z0-9_]{2,20}$'),  -- login name; auth email is <username>@league.invalid
  display_name    text not null,
  team_name       text,
  draft_slot      int check (draft_slot between 1 and 16),  -- DEF draft position; OFF uses the reverse
  is_commissioner boolean not null default false,
  created_at      timestamptz not null default now(),
  unique (league_id, username),
  unique (league_id, user_id),
  unique (league_id, draft_slot)
);

-- ---------------------------------------------------------------------------
-- NFL reference data (per season)
-- ---------------------------------------------------------------------------

create table public.nfl_teams (
  season                int  not null,
  abbr                  text not null,  -- nflverse abbreviation (LA, not LAR)
  name                  text not null,
  conference            text check (conference in ('AFC', 'NFC')),
  seed                  int,
  in_playoffs           boolean not null default false,
  eliminated_after_week int,  -- nflverse week of the game they lost; null = still alive
  primary key (season, abbr)
);

create table public.players (
  id             bigint generated always as identity primary key,
  season         int  not null,
  gsis_id        text not null,  -- nflverse player_id, e.g. 00-0033873
  espn_id        text,
  full_name      text not null,
  short_name     text not null,  -- nflverse player_name, e.g. B.Young
  team           text not null,
  position       text,
  position_group text not null check (position_group in ('QB', 'RB', 'WR', 'TE', 'DL', 'LB', 'DB')),
  side           public.side not null,
  headshot_url   text,
  unique (season, gsis_id),
  unique (season, espn_id),
  foreign key (season, team) references public.nfl_teams (season, abbr),
  check (side = case when position_group in ('QB', 'RB', 'WR', 'TE') then 'OFF'::public.side else 'DEF'::public.side end)
);
create index on public.players (season, team);

-- ---------------------------------------------------------------------------
-- Draft
-- ---------------------------------------------------------------------------

create table public.drafts (
  id                  uuid primary key default gen_random_uuid(),
  league_id           uuid not null references public.leagues (id) on delete cascade,
  phase               public.side not null,  -- DEF is drafted first, then OFF
  rounds              int  not null check (rounds between 1 and 40),
  pick_seconds        int  not null default 90 check (pick_seconds between 5 and 3600),
  status              public.draft_status not null default 'pending',
  current_pick_id     bigint,  -- FK added below (draft_picks references drafts)
  pick_deadline       timestamptz,
  paused_remaining_ms int,
  paused_from_status  public.draft_status check (paused_from_status in ('live', 'makeup')),
  started_at          timestamptz,
  completed_at        timestamptz,
  unique (league_id, phase)
);

create table public.draft_picks (
  id            bigint generated always as identity primary key,
  draft_id      uuid not null references public.drafts (id) on delete cascade,
  overall       int  not null,  -- 1-based, snake order
  round         int  not null,
  pick_in_round int  not null,
  member_id     uuid not null references public.members (id),
  player_id     bigint references public.players (id),
  status        public.pick_status not null default 'pending',
  made_at       timestamptz,
  made_by       uuid references auth.users (id),  -- differs from the member's user when the commissioner picks
  missed_at     timestamptz,  -- last time the clock ran out; orders the makeup queue
  unique (draft_id, overall),
  unique (draft_id, player_id),
  check ((player_id is null) = (status in ('pending', 'missed')))
);
create index on public.draft_picks (draft_id, status, missed_at);

alter table public.drafts
  add constraint drafts_current_pick_fk foreign key (current_pick_id) references public.draft_picks (id) on delete set null;

-- ---------------------------------------------------------------------------
-- Games and stats (written only by the worker, with the service-role key)
-- ---------------------------------------------------------------------------

create table public.games (
  id            text primary key,  -- nflverse game_id, e.g. 2026_19_BUF_KC
  season        int  not null,
  week          int  not null check (week between 19 and 22),  -- 19 WC, 20 DIV, 21 CONF, 22 SB
  espn_event_id text unique,
  away_team     text not null,
  home_team     text not null,
  kickoff       timestamptz,
  status        text not null default 'scheduled' check (status in ('scheduled', 'in_progress', 'final')),
  away_score    int,
  home_score    int,
  final_source  public.stat_source,  -- null until final; 'nflverse' once official stats replaced ESPN's
  updated_at    timestamptz not null default now()
);

create table public.player_game_stats (
  player_id  bigint not null references public.players (id) on delete cascade,
  game_id    text   not null references public.games (id) on delete cascade,
  week       int    not null,
  stats      jsonb  not null default '{}',  -- raw stat columns, keyed by nflverse column name
  points     numeric(8, 2) not null,       -- worker/scoring.py score_game(): the only scoring implementation
  source     public.stat_source not null,
  updated_at timestamptz not null default now(),
  primary key (player_id, game_id)
);
create index on public.player_game_stats (game_id);

-- Mirrors worker/scoring.py (OFFENSE_RULES / DEFENSE_RULES); worker/tests/test_rules_seed.py keeps
-- them in sync. Read by the Rules page. Points = stat * points / per.
create table public.scoring_rules (
  side       public.side not null,
  stat       text not null,
  label      text not null,
  points     numeric not null,
  per        int  not null default 1,
  sort_order int  not null,
  primary key (side, stat)
);

create table public.worker_heartbeat (
  id           int primary key default 1 check (id = 1),
  last_run_at  timestamptz,
  last_poll_at timestamptz,
  last_error   text,
  last_error_at timestamptz,
  run_url      text
);
insert into public.worker_heartbeat (id) values (1);

-- ---------------------------------------------------------------------------
-- Access helpers
-- ---------------------------------------------------------------------------

create function public.is_league_member(p_league uuid) returns boolean
language sql stable security definer set search_path = '' as $$
  select exists (select 1 from public.members m where m.league_id = p_league and m.user_id = auth.uid());
$$;

create function public.is_commissioner(p_league uuid) returns boolean
language sql stable security definer set search_path = '' as $$
  select exists (
    select 1 from public.members m
    where m.league_id = p_league and m.user_id = auth.uid() and m.is_commissioner
  );
$$;

-- Any invited manager of any league (used for reference data that isn't league-specific).
create function public.is_any_member() returns boolean
language sql stable security definer set search_path = '' as $$
  select exists (select 1 from public.members m where m.user_id = auth.uid());
$$;

-- ---------------------------------------------------------------------------
-- Row-level security: read-only for members, no client writes
-- ---------------------------------------------------------------------------

alter table public.leagues           enable row level security;
alter table public.members           enable row level security;
alter table public.nfl_teams         enable row level security;
alter table public.players           enable row level security;
alter table public.drafts            enable row level security;
alter table public.draft_picks       enable row level security;
alter table public.games             enable row level security;
alter table public.player_game_stats enable row level security;
alter table public.scoring_rules     enable row level security;
alter table public.worker_heartbeat  enable row level security;

create policy "members read their league" on public.leagues
  for select to authenticated using (public.is_league_member(id));
create policy "members read league members" on public.members
  for select to authenticated using (public.is_league_member(league_id));
create policy "members read drafts" on public.drafts
  for select to authenticated using (public.is_league_member(league_id));
create policy "members read picks" on public.draft_picks
  for select to authenticated using (
    public.is_league_member((select d.league_id from public.drafts d where d.id = draft_id))
  );

create policy "members read teams"   on public.nfl_teams         for select to authenticated using (public.is_any_member());
create policy "members read players" on public.players           for select to authenticated using (public.is_any_member());
create policy "members read games"   on public.games             for select to authenticated using (public.is_any_member());
create policy "members read stats"   on public.player_game_stats for select to authenticated using (public.is_any_member());
create policy "members read rules"   on public.scoring_rules     for select to authenticated using (public.is_any_member());
create policy "members read worker"  on public.worker_heartbeat  for select to authenticated using (public.is_any_member());

-- Defense in depth: signed-out visitors get nothing, and signed-in users can't write directly
-- even if a policy is added by mistake later.
revoke all on all tables in schema public from anon;
revoke insert, update, delete, truncate on all tables in schema public from authenticated;
alter default privileges in schema public revoke all on tables from anon;
alter default privileges in schema public revoke insert, update, delete, truncate on tables from authenticated;

-- ---------------------------------------------------------------------------
-- Realtime: clients subscribe to these (Realtime applies the select policies above)
-- ---------------------------------------------------------------------------

alter publication supabase_realtime add table
  public.leagues, public.members, public.drafts, public.draft_picks, public.games, public.player_game_stats;
