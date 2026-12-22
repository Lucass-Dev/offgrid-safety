"""
Contour précis de la France métropolitaine et de la Corse (IGN Admin Express, france_metropole.json).

Remplace, pour choisir les zones blanches, le contour à ~80 points d'open_meteo.py : il laissait passer
des cellules en Espagne, en Italie, en Andorre, en Belgique ou en mer (22 % des zones blanches à terre),
et oubliait des bords de la France. L'ARCEP n'a aucune donnée hors de France : ces cellules étaient
toutes comptées à tort comme « zones blanches confirmées ».

Test par ligne de latitude : on calcule une seule fois où la ligne traverse le contour, puis chaque
longitude se teste par dichotomie. Aucune dépendance.
"""
from __future__ import annotations

import json
from bisect import bisect_right
from functools import lru_cache
from pathlib import Path

PATH = Path(__file__).with_name("france_metropole.json")


@lru_cache(maxsize=1)
def edges() -> list[tuple[float, float, float, float]]:
    data = json.loads(PATH.read_text(encoding="utf-8"))
    return [(a[0], a[1], b[0], b[1]) for poly in data["polygons"] for ring in poly
            for a, b in zip(ring, ring[1:] + ring[:1]) if a[1] != b[1]]


@lru_cache(maxsize=1)
def bbox() -> tuple[float, float, float, float]:
    """(lon_min, lat_min, lon_max, lat_max)"""
    e = edges()
    return (min(min(s[0], s[2]) for s in e), min(min(s[1], s[3]) for s in e),
            max(max(s[0], s[2]) for s in e), max(max(s[1], s[3]) for s in e))


@lru_cache(maxsize=4096)
def crossings(lat: float) -> tuple[float, ...]:
    return tuple(sorted((x2 - x1) * (lat - y1) / (y2 - y1) + x1
                        for x1, y1, x2, y2 in edges() if (y1 > lat) != (y2 > lat)))


def inside(lon: float, lat: float) -> bool:
    """Vrai si le point est en France métropolitaine ou en Corse (règle pair-impair)."""
    return bisect_right(crossings(lat), lon) % 2 == 1
