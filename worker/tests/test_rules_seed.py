"""The scoring_rules rows seeded in SQL (shown on the Rules page) must match worker/scoring.py."""

import re
from pathlib import Path

from scoring import RULES

MIGRATIONS = Path(__file__).resolve().parents[2] / "supabase" / "migrations"
ROW = re.compile(r"\('(OFF|DEF)', '(\w+)', '((?:[^']|'')*)', (-?[\d.]+), (\d+), (\d+)\)")


def test_sql_seed_matches_scoring_py():
    sql = "\n".join(p.read_text(encoding="utf-8") for p in sorted(MIGRATIONS.glob("*.sql")))
    seeded = [
        (side, stat, label.replace("''", "'"), float(points), int(per), int(order))
        for side, stat, label, points, per, order in ROW.findall(sql)
    ]
    expected = [
        (side, r.stat, r.label, float(r.points), r.per, i)
        for side, rules in RULES.items()
        for i, r in enumerate(rules, 1)
    ]
    assert seeded == expected
