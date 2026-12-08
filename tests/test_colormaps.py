"""Custom colormaps: the tables match their sources and the API serves them."""

import csv
import io
from importlib.resources import files

import numpy as np
import pytest
from PIL import Image

from titiler.cmr import colormaps


def test_usgs_files_match_provider_csv():
    """The USGS JSON files reproduce the provider's CSV (NBR reversed)."""
    source = files("titiler.cmr") / "cmap_data" / "sources"
    rows = csv.DictReader(
        io.StringIO((source / "usgs_spectral_index_color_ramps.csv").read_text())
    )
    expected: dict[str, dict[float, str]] = {}
    for row in rows:
        name = f"usgs_{row['index'].lower()}"
        expected.setdefault(name, {})[float(row["value"])] = row["hex"].upper()

    # Deliberate: NBR follows USGS's preview image, which runs opposite to the
    # CSV, so its colors are the CSV's in reverse order (see usgs_nbr.json).
    nbr = expected["usgs_nbr"]
    expected["usgs_nbr"] = dict(zip(nbr, reversed(nbr.values())))

    actual = {
        name: {float(k): v.upper() for k, v in spec["stops"].items()}
        for name, spec in colormaps.SPECS.items()
        if name.startswith("usgs_")
    }

    assert actual == expected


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

    # USGS took these ramps from ColorBrewer, which rio-tiler also ships, so
    # the interpolation should reproduce rio-tiler's tables.
    for name, builtin in [
        ("usgs_ndvi_evi", "brbg"),
        ("usgs_ndmi", "rdbu"),
        ("usgs_nbr", "puor"),
    ]:
        ours = np.array(list(colormaps.cmap.get(name).values()))
        theirs = np.array(list(colormaps.cmap.get(builtin).values()))
        assert np.abs(ours - theirs).max() <= 1, name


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
    name = "usgs_ndvi_evi"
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
