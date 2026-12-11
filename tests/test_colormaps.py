"""Custom colormaps: the tables match their sources and the API serves them."""

import csv
import io
from importlib.resources import files
from urllib.parse import urlparse

import numpy as np
import pytest
from PIL import Image

from titiler.cmr import colormaps


@pytest.mark.parametrize("spec", colormaps.SPECS.values(), ids=colormaps.SPECS.keys())
def test_file_follows_schema(spec):
    """Each file has the documented keys and no others."""
    assert isinstance(spec["source"], str)
    assert urlparse(spec["reference"]).scheme == "https"
    assert isinstance(spec.get("notes", ""), str)
    assert set(spec) - {"source", "reference", "notes"} == {"stops"}


# Each index in the USGS CSV and the colormap that renders it. The JSON files
# copy two ramps; the other three are rio-tiler built-ins. The CSV lists NBR's
# colors purple-first (puor_r); we recommend puor, so burned areas are brown.
CSV_COLORMAPS = {
    "NDVI_EVI": "brbg",
    "SAVI_MSAVI": "brgn",
    "NBR": "puor_r",
    "NDMI": "rdbu",
    "NDSI": "ndsi",
}


def test_colormaps_match_provider_csv():
    """Every USGS ramp is either copied exactly or matches a built-in."""
    source = files("titiler.cmr") / "cmap_data" / "sources"
    rows = csv.DictReader(
        io.StringIO((source / "usgs_spectral_index_color_ramps.csv").read_text())
    )
    stops: dict[str, dict[str, str]] = {}
    for row in rows:
        stops.setdefault(row["index"], {})[row["value"]] = row["hex"].upper()

    assert stops.keys() == CSV_COLORMAPS.keys()
    for index, name in CSV_COLORMAPS.items():
        if name in colormaps.SPECS:
            ours = {
                float(k): v.upper() for k, v in colormaps.SPECS[name]["stops"].items()
            }
            assert ours == {float(k): v for k, v in stops[index].items()}, index
        else:
            # USGS took these from ColorBrewer, which rio-tiler also ships.
            from_csv = np.array(
                list(colormaps._build({"stops": stops[index]}).values())
            )
            builtin = np.array(list(colormaps.cmap.get(name).values()))
            assert np.abs(from_csv - builtin).max() <= 1, index


def test_tables_interpolate_stops():
    """Every table has 256 rows from the first to the last stop color."""
    for name, spec in colormaps.SPECS.items():
        points = [float(k) for k in spec["stops"]]
        # np.interp silently scrambles the table if stops are out of order.
        assert points == sorted(set(points)), name

        colors = list(spec["stops"].values())
        table = colormaps.cmap.get(name)
        # rio-tiler leaves any 0-255 value without a row transparent.
        assert sorted(table) == list(range(256)), name
        assert table[0] == (*bytes.fromhex(colors[0][1:]), 255), name
        assert table[255] == (*bytes.fromhex(colors[-1][1:]), 255), name


def test_api_serves_custom_colormaps(app):
    """/colorMaps lists the custom colormaps and both backends accept them."""
    listed = {c["id"] for c in app.get("/colorMaps").json()["colormaps"]}
    assert set(colormaps.SPECS) <= listed

    # The colormap_name enum in the OpenAPI schema comes from the registry each
    # factory was given, so this checks both backends were wired up.
    paths = app.get("/api").json()["paths"]
    for backend in ("rasterio", "xarray"):
        params = paths[
            f"/{backend}/tiles/{{tileMatrixSetId}}/{{z}}/{{x}}/{{y}}.{{format}}"
        ]["get"]["parameters"]
        schema = next(p for p in params if p["name"] == "colormap_name")["schema"]
        enum = schema.get("enum") or next(
            s["enum"] for s in schema["anyOf"] if "enum" in s
        )
        assert set(colormaps.SPECS) <= set(enum), backend


@pytest.mark.vcr
def test_rasterio_part_custom_colormap(
    app, mock_cmr_get_assets, rasterio_query_params, mn_bounds
):
    """A rendered PNG uses only colors from the requested custom colormap."""
    name = "brgn"
    response = app.get(
        f"/rasterio/bbox/{','.join(str(coord) for coord in mn_bounds)}/64x64.png",
        params={**rasterio_query_params, "rescale": "0,255", "colormap_name": name},
    )

    assert response.status_code == 200
    assert response.headers["content-type"] == "image/png"

    rgba = np.asarray(Image.open(io.BytesIO(response.content)).convert("RGBA"))
    opaque = {tuple(int(c) for c in px) for px in rgba.reshape(-1, 4) if px[3]}
    assert opaque, "expected some opaque pixels"
    assert opaque <= set(colormaps.cmap.get(name).values())
