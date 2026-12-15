"""Test CMRTilerFactory assets endpoints."""

import pytest
from httpx2 import MockTransport, Response


def _cmr_granule(
    concept_id: str,
    native_id: str,
    bounds: tuple[float, float, float, float],
) -> dict:
    """Build a CMR UMM JSON granule whose footprint is a bounding rectangle."""
    west, south, east, north = bounds
    return {
        "meta": {
            "concept-id": concept_id,
            "native-id": native_id,
            "collection-concept-id": "C123-PROV",
        },
        "umm": {
            "SpatialExtent": {
                "HorizontalSpatialDomain": {
                    "Geometry": {
                        "BoundingRectangles": [
                            {
                                "WestBoundingCoordinate": west,
                                "EastBoundingCoordinate": east,
                                "NorthBoundingCoordinate": north,
                                "SouthBoundingCoordinate": south,
                            }
                        ]
                    }
                }
            }
        },
    }


def _cmr_page(*items: dict) -> MockTransport:
    """Build a CMR that answers every granule search with one page of items."""
    return MockTransport(
        lambda request: Response(200, json={"hits": len(items), "items": list(items)})
    )


def _granule_features(body: dict) -> list[tuple[str, str, str, str, str]]:
    """List each feature's type, geometry type, id, granule UR, and collection."""
    return [
        (
            feature["type"],
            feature["geometry"]["type"],
            feature["properties"]["id"],
            feature["properties"]["granule_ur"],
            feature["properties"]["collection_concept_id"],
        )
        for feature in body["features"]
    ]


def test_bbox_assets_returns_granule_list(client_for):
    """Test that /bbox/.../granules returns a JSON list of granules by default."""
    cmr = _cmr_page(
        _cmr_granule("G1-PROV", "granule-1", (-100, 40, -95, 50)),
        _cmr_granule("G2-PROV", "granule-2", (-95, 40, -90, 50)),
    )
    response = client_for(cmr).get(
        "/bbox/-100,40,-90,50/granules",
        params={"collection_concept_id": "C123-PROV"},
    )
    assert response.status_code == 200
    assert [granule["id"] for granule in response.json()] == ["G1-PROV", "G2-PROV"]


def test_bbox_assets_returns_feature_collection(client_for):
    """Test that /bbox/.../granules?f=geojson returns a GeoJSON FeatureCollection."""
    cmr = _cmr_page(
        _cmr_granule("G1-PROV", "granule-1", (-100, 40, -95, 50)),
        _cmr_granule("G2-PROV", "granule-2", (-95, 40, -90, 50)),
    )
    response = client_for(cmr).get(
        "/bbox/-100,40,-90,50/granules",
        params={"collection_concept_id": "C123-PROV", "f": "geojson"},
    )
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json()["type"] == "FeatureCollection"
    assert _granule_features(response.json()) == [
        ("Feature", "Polygon", "G1-PROV", "granule-1", "C123-PROV"),
        ("Feature", "Polygon", "G2-PROV", "granule-2", "C123-PROV"),
    ]


def test_point_assets_returns_granule_list(client_for):
    """Test that /point/.../granules returns a JSON list of granules by default."""
    cmr = _cmr_page(_cmr_granule("G1-PROV", "granule-1", (-100, 40, -90, 50)))
    response = client_for(cmr).get(
        "/point/-95,45/granules",
        params={"collection_concept_id": "C123-PROV"},
    )
    assert response.status_code == 200
    assert [granule["id"] for granule in response.json()] == ["G1-PROV"]


def test_point_assets_returns_feature_collection(client_for):
    """Test that /point/.../granules?f=geojson returns a GeoJSON FeatureCollection."""
    cmr = _cmr_page(_cmr_granule("G1-PROV", "granule-1", (-100, 40, -90, 50)))
    response = client_for(cmr).get(
        "/point/-95,45/granules",
        params={"collection_concept_id": "C123-PROV", "f": "geojson"},
    )
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json()["type"] == "FeatureCollection"
    assert _granule_features(response.json()) == [
        ("Feature", "Polygon", "G1-PROV", "granule-1", "C123-PROV"),
    ]


def test_tile_assets_returns_granule_list(client_for):
    """Test that /tiles/.../granules returns a JSON list of granules by default."""
    cmr = _cmr_page(
        _cmr_granule("G1-PROV", "granule-1", (-100, 40, -95, 50)),
        _cmr_granule("G2-PROV", "granule-2", (-95, 40, -90, 50)),
    )
    response = client_for(cmr).get(
        "/tiles/WebMercatorQuad/0/0/0/granules",
        params={"collection_concept_id": "C123-PROV"},
    )
    assert response.status_code == 200
    assert [granule["id"] for granule in response.json()] == ["G1-PROV", "G2-PROV"]


def test_tile_assets_returns_feature_collection(client_for):
    """Test that /tiles/.../granules?f=geojson returns a GeoJSON FeatureCollection."""
    cmr = _cmr_page(
        _cmr_granule("G1-PROV", "granule-1", (-100, 40, -95, 50)),
        _cmr_granule("G2-PROV", "granule-2", (-95, 40, -90, 50)),
    )
    response = client_for(cmr).get(
        "/tiles/WebMercatorQuad/0/0/0/granules",
        params={"collection_concept_id": "C123-PROV", "f": "geojson"},
    )
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json()["type"] == "FeatureCollection"
    assert _granule_features(response.json()) == [
        ("Feature", "Polygon", "G1-PROV", "granule-1", "C123-PROV"),
        ("Feature", "Polygon", "G2-PROV", "granule-2", "C123-PROV"),
    ]


def test_bbox_assets_empty_result(client_for):
    """Test that an empty granule result returns an empty list."""
    response = client_for(_cmr_page()).get(
        "/bbox/-100,40,-90,50/granules",
        params={"collection_concept_id": "C123-PROV"},
    )
    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.parametrize("prefix", ["/xarray", "/rasterio"])
def test_prefixed_assets_routes_do_not_exist(app, prefix):
    """The granules routes are served only at the root, not under a backend prefix."""
    response = app.get(
        f"{prefix}/bbox/-100,40,-90,50/granules",
        params={"collection_concept_id": "C123-PROV"},
    )
    assert response.status_code == 404
