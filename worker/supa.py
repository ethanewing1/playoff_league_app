"""Minimal Supabase PostgREST + Auth admin client for the worker and admin scripts.

Uses the service-role (secret) key, which bypasses RLS: server-side only.
Config comes from the environment, or from the repo-root .env when run locally.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Iterable

import requests

REPO_ROOT = Path(__file__).resolve().parents[1]


class Supabase:
    def __init__(self, url: str, key: str, timeout: float = 30):
        self.url = url.rstrip("/")
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers["apikey"] = key
        # New-style secret keys (sb_secret_...) go in `apikey` only; legacy JWT keys also as Bearer.
        if not key.startswith("sb_"):
            self.session.headers["Authorization"] = f"Bearer {key}"

    @classmethod
    def from_env(cls) -> "Supabase":
        try:
            from dotenv import load_dotenv

            load_dotenv(REPO_ROOT / ".env")
        except ImportError:
            pass
        return cls(os.environ["SUPABASE_URL"], os.environ["SUPABASE_SERVICE_ROLE_KEY"])

    # -- PostgREST ---------------------------------------------------------------

    def _check(self, r: requests.Response) -> Any:
        if r.status_code >= 400:
            raise RuntimeError(f"{r.request.method} {r.url} -> {r.status_code}: {r.text[:500]}")
        return r.json() if r.content else None

    def select(self, table: str, **params: str) -> list[dict]:
        """select('players', select='id,gsis_id', season='eq.2025'). Pages through all rows."""
        out: list[dict] = []
        page = 1000
        while True:
            r = self.session.get(
                f"{self.url}/rest/v1/{table}",
                params=params,
                headers={"Range-Unit": "items", "Range": f"{len(out)}-{len(out) + page - 1}"},
                timeout=self.timeout,
            )
            rows = self._check(r)
            out.extend(rows)
            if len(rows) < page:
                return out

    def insert(
        self,
        table: str,
        rows: Iterable[dict],
        *,
        upsert: bool = False,
        on_conflict: str | None = None,
        returning: bool = True,
        batch: int = 500,
    ) -> list[dict]:
        rows = list(rows)
        prefer = ["return=representation" if returning else "return=minimal"]
        if upsert:
            prefer.append("resolution=merge-duplicates")
        params = {"on_conflict": on_conflict} if on_conflict else {}
        out: list[dict] = []
        for i in range(0, len(rows), batch):
            r = self.session.post(
                f"{self.url}/rest/v1/{table}",
                json=rows[i : i + batch],
                params=params,
                headers={"Prefer": ",".join(prefer)},
                timeout=self.timeout,
            )
            res = self._check(r)
            if returning:
                out.extend(res)
        return out

    def update(self, table: str, values: dict, **filters: str) -> None:
        self._check(self.session.patch(f"{self.url}/rest/v1/{table}", json=values, params=filters, timeout=self.timeout))

    def delete(self, table: str, **filters: str) -> None:
        if not filters:
            raise ValueError("refusing to delete without a filter")
        self._check(self.session.delete(f"{self.url}/rest/v1/{table}", params=filters, timeout=self.timeout))

    def rpc(self, fn: str, **args: Any) -> Any:
        return self._check(self.session.post(f"{self.url}/rest/v1/rpc/{fn}", json=args, timeout=self.timeout))

    # -- Auth admin ----------------------------------------------------------------

    def admin_update_user(self, user_id: str, **attrs: Any) -> dict:
        return self._check(self.session.put(f"{self.url}/auth/v1/admin/users/{user_id}", json=attrs, timeout=self.timeout))

    def admin_delete_user(self, user_id: str) -> None:
        self._check(self.session.delete(f"{self.url}/auth/v1/admin/users/{user_id}", timeout=self.timeout))
