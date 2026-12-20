"""Tests for reader.py"""

import os
import re
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest
import xarray as xr
from titiler.core.errors import BadRequestError

from titiler.cmr.models import Granule, GranuleSpatialExtent, RelatedUrl
from titiler.cmr.reader import MultiBaseGranuleReader, get_variables


def test_unknown_variable_raises() -> None:
    """An unknown variable is a client error that keeps xarray's suggestion."""
    ds = xr.Dataset(
        {"weight": (("lat", "lon"), np.ones((2, 3)))},
        coords={"lat": [0.0, 1.0], "lon": [0.0, 1.0, 2.0]},
    )

    with pytest.raises(BadRequestError, match="Did you mean"):
        get_variables(ds, ["wieght"])


@pytest.mark.parametrize("qa_dims", [("lat_qa", "lon_qa"), ("lat", "lon_qa")])
def test_mask_on_another_grid_raises(qa_dims: tuple[str, str]) -> None:
    """Variables on different grids are a 400."""
    ds = xr.Dataset(
        {
            "sst": (("lat", "lon"), np.ones((2, 3))),
            "qa": (qa_dims, np.zeros((2, 4))),
        },
        coords={"lat": [0.0, 1.0], "lon": [0.0, 1.0, 2.0]},
    )

    with pytest.raises(BadRequestError, match=re.escape(f"qa {qa_dims}")):
        get_variables(ds, ["sst", "qa"], expression="where(b2 < 0.15, b1, nan)")


def test_time_without_sel_raises() -> None:
    """A time dimension with no sel is a 400."""
    ds = xr.Dataset(
        {
            "sst": (("time", "lat", "lon"), np.ones((2, 2, 3))),
            "ice": (("lat", "lon"), np.zeros((2, 3))),
        },
        coords={
            "time": np.array(["2024-01-01", "2024-01-02"], dtype="datetime64[ns]"),
            "lat": [0.0, 1.0],
            "lon": [0.0, 1.0, 2.0],
        },
    )

    with pytest.raises(BadRequestError, match="must select one value"):
        get_variables(ds, ["sst", "ice"], expression="where(b2 < 0.15, b1, nan)")


def test_variables_on_different_coordinates_raise() -> None:
    """Variables whose coordinates differ under the same dimension names fail."""
    dt = xr.DataTree.from_dict(
        {
            "a": xr.Dataset(
                {"sst": (("lat", "lon"), np.ones((2, 3)))},
                coords={"lat": [0.0, 1.0], "lon": [0.0, 1.0, 2.0]},
            ),
            "b": xr.Dataset(
                {"qa": (("lat", "lon"), np.ones((2, 3)))},
                coords={"lat": [0.5, 1.5], "lon": [0.0, 1.0, 2.0]},
            ),
        }
    )

    with pytest.raises(BadRequestError, match="must share a grid"):
        get_variables(dt, ["a/sst", "b/qa"])  # type: ignore[arg-type]


def test_time_invariant_mask_with_sel() -> None:
    """A (lat, lon) mask stacks with (time, lat, lon) data once sel picks a time."""
    ds = xr.Dataset(
        {
            "sst": (("time", "lat", "lon"), np.ones((2, 2, 3))),
            "ice": (("lat", "lon"), np.zeros((2, 3))),
        },
        coords={
            "time": np.array(["2024-01-01", "2024-01-02"], dtype="datetime64[ns]"),
            "lat": [0.0, 1.0],
            "lon": [0.0, 1.0, 2.0],
        },
    )

    da = get_variables(
        ds,
        ["sst", "ice"],
        sel=["time=2024-01-02"],
        expression="where(b2 < 0.15, b1, nan)",
    )

    assert da.dims == ("y", "x")


def test_open_dataset_with_cache_disabled(tmp_path: Path) -> None:
    """open_dataset opens a granule when TITILER_CMR_CACHE_DISABLE is set (#278)."""
    path = tmp_path / "granule.nc"
    xr.Dataset({"sst": (("y", "x"), np.zeros((2, 3)))}).to_netcdf(
        path, engine="h5netcdf"
    )
    code = f"from titiler.cmr.reader import open_dataset; open_dataset('file://{path}')"

    result = subprocess.run(
        [sys.executable, "-c", code],
        env={**os.environ, "TITILER_CMR_CACHE_DISABLE": "true"},
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stderr


def _cog_granule() -> Granule:
    """A granule with one GeoTIFF, over HTTPS and in S3."""
    return Granule(
        id="G1234-TEST",
        granule_ur="ECO_L4T_ESI.tif",
        collection_concept_id="C1234-TEST",
        related_urls=[
            RelatedUrl(**{"URL": "https://example.com/ESI.tif", "Type": "GET DATA"}),
            RelatedUrl(
                **{"URL": "s3://bucket/ESI.tif", "Type": "GET DATA VIA DIRECT ACCESS"}
            ),
        ],
        spatial_extent=GranuleSpatialExtent.model_validate(
            {
                "HorizontalSpatialDomain": {
                    "Geometry": {
                        "BoundingRectangles": [
                            {
                                "WestBoundingCoordinate": -120,
                                "EastBoundingCoordinate": -119,
                                "NorthBoundingCoordinate": 37,
                                "SouthBoundingCoordinate": 36,
                            }
                        ]
                    }
                }
            }
        ),
    )


def test_https_read_sends_the_earthdata_token() -> None:
    """An HTTPS read gives GDAL the Earthdata Login token as a bearer header."""
    reader = MultiBaseGranuleReader(_cog_granule(), auth_token="secret")
    asset = reader.get_asset_list()[0]

    info = reader._get_asset_info(asset)

    assert info["url"] == "https://example.com/ESI.tif"
    assert info["env"] == {"GDAL_HTTP_HEADERS": "Authorization: Bearer secret"}


@pytest.mark.parametrize(("s3_access", "auth_token"), [(False, None), (True, "secret")])
def test_read_without_https_token_sends_no_header(
    s3_access: bool, auth_token: str | None
) -> None:
    """S3 reads, and HTTPS reads without a token, set no HTTP header."""
    reader = MultiBaseGranuleReader(
        _cog_granule(), s3_access=s3_access, auth_token=auth_token
    )
    asset = reader.get_asset_list()[0]

    info = reader._get_asset_info(asset)

    assert "GDAL_HTTP_HEADERS" not in info["env"]
