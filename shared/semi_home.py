"""
Backyard-only Semi-Home adjustment for CBB and CFB neutral-site games.

Triggers ONLY when a neutral-site game is genuinely in one team's backyard:
  - Closest team campus <= 100 miles from the venue, AND
  - Opponent campus >= 300 miles from the venue.

Adjustment is smooth, symmetric (sign-flips if Home/Away are swapped), and
calibrated to Vegas/empirical neutral proximity (+0.35 pts per log-distance unit,
capped at +/- 1.25 pts). True neutral sites (Maui, Vegas, equal-distance pods)
receive exactly 0.0 pts.
"""

from __future__ import annotations

import json
import math
import os
from functools import lru_cache

BACKYARD_MAX_DIST_MI = 100.0
BACKYARD_OPP_MIN_DIST_MI = 300.0
SEMI_HOME_K = 0.35
SEMI_HOME_CAP = 1.25

_GEO_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "geo_lookup.json")


@lru_cache(maxsize=1)
def _load_geo() -> tuple[dict[str, list[float]], dict[str, list[float]]]:
    if not os.path.exists(_GEO_PATH):
        return {}, {}
    with open(_GEO_PATH, encoding="utf-8") as f:
        data = json.load(f)
    return data.get("campuses", {}), data.get("cities", {})


def _lookup_city(city: str | None, state: str | None) -> tuple[float, float] | None:
    _, cities = _load_geo()
    c = (city or "").strip().lower()
    s = (state or "").strip().lower()
    if not c:
        return None
    for key in (
        f"{c}|{s}",
        f"{c}|",
        f"{c.replace('saint ', 'st. ').replace('fort ', 'ft. ')}|{s}",
        f"{c.replace('st. ', 'saint ')}|{s}",
    ):
        val = cities.get(key)
        if val is not None:
            return (float(val[0]), float(val[1]))
    return None


def _lookup_campus(team_name: str | None) -> tuple[float, float] | None:
    if not team_name:
        return None
    campuses, _ = _load_geo()
    val = campuses.get(str(team_name).strip())
    if val is not None:
        return (float(val[0]), float(val[1]))
    return None


def _haversine_miles(c1: tuple[float, float], c2: tuple[float, float]) -> float:
    lat1, lon1 = map(math.radians, c1)
    lat2, lon2 = map(math.radians, c2)
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = math.sin(dlat / 2.0) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2.0) ** 2
    return 3958.8 * 2.0 * math.asin(math.sqrt(a))


def compute_semi_home(
    away_name: str | None,
    home_name: str | None,
    venue_city: str | None,
    venue_state: str | None,
    neutral: int = 1,
) -> dict:
    """
    Compute backyard-only semi-home adjustment (from the listed home team's perspective).

    Returns:
        {
            "adj": float (positive favors home_name, negative favors away_name),
            "team": str | None (the backyard team name, if triggered),
            "dist_mi": int | None (backyard team's distance in miles),
            "opp_dist_mi": int | None (opponent's distance in miles),
        }
    """
    empty = {"adj": 0.0, "team": None, "dist_mi": None, "opp_dist_mi": None}
    if int(neutral or 0) != 1:
        return empty

    v_coord = _lookup_city(venue_city, venue_state)
    c_home = _lookup_campus(home_name)
    c_away = _lookup_campus(away_name)
    if v_coord is None or c_home is None or c_away is None:
        return empty

    dist_home = _haversine_miles(c_home, v_coord)
    dist_away = _haversine_miles(c_away, v_coord)
    min_d = min(dist_home, dist_away)
    max_d = max(dist_home, dist_away)

    if min_d > BACKYARD_MAX_DIST_MI or max_d < BACKYARD_OPP_MIN_DIST_MI:
        return empty

    prox = math.log((dist_away + 25.0) / (dist_home + 25.0))
    adj = max(-SEMI_HOME_CAP, min(SEMI_HOME_CAP, SEMI_HOME_K * prox))
    local_team = str(home_name) if dist_home < dist_away else str(away_name)
    return {
        "adj": round(adj, 2),
        "team": local_team,
        "dist_mi": int(round(min_d)),
        "opp_dist_mi": int(round(max_d)),
    }
