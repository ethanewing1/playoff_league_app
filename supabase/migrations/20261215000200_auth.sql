-- Invite-only username + password auth. No email is ever sent.
--
-- Supabase Auth keys accounts by email, so the frontend signs up / signs in with
-- `<username>@league.invalid` (`.invalid` is a reserved TLD that can never receive mail).
-- Managers only ever type their username.
--
-- Dashboard setting (manual, once): Authentication -> Sign In / Providers -> Email:
-- enabled, "Confirm email" OFF.
--
-- Allowlist: a BEFORE INSERT trigger on auth.users rejects any username that isn't on a
-- league's `members` list (or already has an account). This is used instead of the
-- "Before User Created" auth hook because it needs no dashboard setup and works on every
-- plan. A rejected sign-up reaches the client as "Database error saving new user"; the
-- login page shows its own friendly message for that.
-- An AFTER INSERT trigger then links the new auth user to its member row.
-- Forgotten password: the commissioner resets it with the service-role admin API.

create function public.username_from_auth_email(p_email text) returns text
language sql immutable set search_path = '' as $$
  select case
    when lower(p_email) like '%@league.invalid' then split_part(lower(p_email), '@', 1)
  end;
$$;

create function public.enforce_member_allowlist() returns trigger
language plpgsql security definer set search_path = '' as $$
declare
  v_username text := public.username_from_auth_email(new.email);
begin
  if v_username is null
     or not exists (select 1 from public.members m where m.username = v_username and m.user_id is null) then
    raise exception 'username % is not on the league list or already has an account', coalesce(v_username, new.email)
      using errcode = 'P0001';
  end if;
  return new;
end;
$$;

create trigger enforce_member_allowlist
  before insert on auth.users
  for each row execute function public.enforce_member_allowlist();

create function public.link_member_on_signup() returns trigger
language plpgsql security definer set search_path = '' as $$
begin
  update public.members m
     set user_id = new.id
   where m.username = public.username_from_auth_email(new.email)
     and m.user_id is null;
  return new;
end;
$$;

create trigger link_member_on_signup
  after insert on auth.users
  for each row execute function public.link_member_on_signup();

revoke execute on function public.enforce_member_allowlist() from public, anon, authenticated;
revoke execute on function public.link_member_on_signup() from public, anon, authenticated;
