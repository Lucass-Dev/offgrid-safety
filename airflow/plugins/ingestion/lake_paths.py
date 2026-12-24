"""
Arborescence du data lake (convention du sujet) :

    <couche>/<groupe>/<entité>/<version>/<fichiers>
    raw/anfr/antennes/20261224T070000Z/4G.jsonl.gz
    formatted/anfr/antennes/ingest_ts=20261224T070000Z/…
    usage/beacon/cells_hourly/ingest_ts=20261224T070000Z/…

groupe = source, entité = nature des données. Ce dictionnaire est la référence des couches raw et formatted.
"""
ENTITIES = {
    "anfr": "antennes",
    "openmeteo": "previsions",
    "ign": "altimetrie",
    "arcep": "couverture",
    "vigilance": "cartes",
    "celestrak": "orbites",
    "vizier": "etoiles",
    "jpl": "ephemerides",
}


def table(group: str) -> str:
    """groupe/entité, ex. « anfr/antennes »."""
    return f"{group}/{ENTITIES[group]}"
