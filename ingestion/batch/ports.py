"""Load port reference data into bronze.

    wpi      NGA World Port Index, via an ArcGIS FeatureServer mirror -> bronze/ports_wpi
    locode   UN/LOCODE code list (DataHub mirror CSV)                 -> bronze/ports_unlocode

Usage:  uv run python ingestion/batch/ports.py [wpi|locode|all]   (default: all)

Config (env):
    WPI_URL      FeatureServer layer URL (default: the mirror below)
    LOCODE_URL   CSV URL (default: datahub.io/core/un-locode)
"""

import csv
import io
import logging
import os
import sys
from datetime import UTC, datetime

import httpx

import common

log = logging.getLogger("ais.batch.ports")

DEFAULT_WPI_URL = (
    "https://services2.arcgis.com/jUpNdisbWqRpMo35/ArcGIS/rest/services/"
    "WPI_Ports2017/FeatureServer/0"
)
DEFAULT_LOCODE_URL = "https://datahub.io/core/un-locode/r/code-list.csv"
WPI_PAGE_SIZE = 2000


def fetch_wpi(client: httpx.Client, layer_url: str) -> list[dict]:
    """All WPI features' attributes, paginated (the service caps a page at 5000)."""
    out: list[dict] = []
    while True:
        data = common.get(
            client,
            f"{layer_url}/query",
            {
                "where": "1=1",
                "outFields": "*",
                "returnGeometry": "false",
                "orderByFields": "OBJECTID",
                "resultOffset": len(out),
                "resultRecordCount": WPI_PAGE_SIZE,
                "f": "json",
            },
        ).json()
        if "error" in data:
            raise RuntimeError(f"WPI service error: {data['error']}")
        page = [f["attributes"] for f in data.get("features", [])]
        out.extend(page)
        log.info("fetched %d WPI records", len(out))
        if not page or not data.get("exceededTransferLimit"):
            return out


def wpi_items(records: list[dict]) -> list[tuple[str, dict]]:
    items = []
    for r in records:
        number = r.get("World_Port_Index_Number")
        key = str(int(number)) if number is not None else f"objectid:{r['OBJECTID']}"
        items.append((key, r))
    return items


def fetch_locode(client: httpx.Client, url: str) -> list[dict]:
    text = common.get(client, url).content.decode("utf-8-sig")
    return list(csv.DictReader(io.StringIO(text)))


def locode_items(rows: list[dict]) -> list[tuple[str, dict]]:
    """Key is country+location (e.g. NLRTM). Country-header rows have no location code."""
    items = []
    for i, r in enumerate(rows):
        code = f"{r.get('Country', '')}{r.get('Location', '')}".strip()
        items.append((code if r.get("Location") else f"{code}:row{i}", r))
    return items


def load_wpi(client: httpx.Client, fetched_at: datetime) -> None:
    url = os.getenv("WPI_URL", DEFAULT_WPI_URL)
    items = wpi_items(fetch_wpi(client, url))
    common.write_bronze("ports_wpi", common.build_rows("wpi", items, fetched_at))


def load_locode(client: httpx.Client, fetched_at: datetime) -> None:
    url = os.getenv("LOCODE_URL", DEFAULT_LOCODE_URL)
    items = locode_items(fetch_locode(client, url))
    common.write_bronze("ports_unlocode", common.build_rows("unlocode", items, fetched_at))


def main(argv: list[str]) -> None:
    common.setup()
    which = argv[0] if argv else "all"
    if which not in {"wpi", "locode", "all"}:
        raise SystemExit("usage: ports.py [wpi|locode|all]")
    fetched_at = datetime.now(UTC)
    with common.new_client() as client:
        if which in {"wpi", "all"}:
            load_wpi(client, fetched_at)
        if which in {"locode", "all"}:
            load_locode(client, fetched_at)


if __name__ == "__main__":
    main(sys.argv[1:])
