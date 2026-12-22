"""test titiler-cmr app."""

import pytest
from httpx2 import ConnectError, MockTransport, ReadTimeout


def test_landing(app):
    """Test / endpoint."""
    response = app.get("/")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    body = response.json()
    assert body["title"] == "titiler-cmr"
    assert body["links"]

    response = app.get("/?f=html")
    assert response.status_code == 200
    assert "text/html" in response.headers["content-type"]
    assert "titiler-cmr" in response.text

    # Check accept headers
    response = app.get("/", headers={"accept": "text/html"})
    assert response.status_code == 200
    assert "text/html" in response.headers["content-type"]
    assert "titiler-cmr" in response.text

    # accept quality
    response = app.get(
        "/", headers={"accept": "application/json;q=0.9, text/html;q=1.0"}
    )
    assert response.status_code == 200
    assert "text/html" in response.headers["content-type"]
    assert "titiler-cmr" in response.text

    # accept quality but only json is available
    response = app.get("/", headers={"accept": "text/csv;q=1.0, application/json"})
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    body = response.json()
    assert body["title"] == "titiler-cmr"

    # accept quality but only json is available
    response = app.get("/", headers={"accept": "text/csv;q=1.0, */*"})
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    body = response.json()
    assert body["title"] == "titiler-cmr"

    # Invalid accept, return default
    response = app.get("/", headers={"accept": "text/htm"})
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    body = response.json()
    assert body["title"] == "titiler-cmr"
    assert body["links"]

    # make sure `?f=` has priority over headers
    response = app.get("/?f=json", headers={"accept": "text/html"})
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    body = response.json()
    assert body["title"] == "titiler-cmr"


def test_docs(app):
    """Test /api endpoint."""
    response = app.get("/api")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    body = response.json()
    assert body["openapi"]

    response = app.get("/api.html")
    assert response.status_code == 200
    assert "text/html" in response.headers["content-type"]


def test_conformance(app):
    """Test /conformance endpoint."""
    response = app.get("/conformance")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    body = response.json()
    assert body["conformsTo"]

    response = app.get("/conformance?f=html")
    assert response.status_code == 200
    assert "text/html" in response.headers["content-type"]
    assert "Conformance" in response.text


def test_conformance_lists_the_classes_the_factories_declare(app):
    """/conformance returns the classes the tiler factories declare (#383)."""
    from titiler.cmr.main import TITILER_CONFORMS_TO

    conforms_to = app.get("/conformance").json()["conformsTo"]
    assert conforms_to == sorted(TITILER_CONFORMS_TO)


def test_conformance_leaves_out_oas30_for_an_openapi_31_document(app):
    """/api is OpenAPI 3.1, so the Common OpenAPI 3.0 class is not listed (#413)."""
    assert app.get("/api").json()["openapi"].startswith("3.1")
    conforms_to = app.get("/conformance").json()["conformsTo"]
    assert (
        "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/oas30" not in conforms_to
    )


def test_landing_service_desc_keeps_the_openapi_30_media_type(app):
    """Clients find /api by this exact type, as OGC API Common's A.24 test does (#413)."""
    links = app.get("/").json()["links"]
    service_desc = [link for link in links if link["rel"] == "service-desc"]
    assert [link["type"] for link in service_desc] == [
        "application/vnd.oai.openapi+json;version=3.0"
    ]


@pytest.mark.parametrize(
    "bbox",
    ["a,b,c,d", "1,2,3", "1,2,3,4,5", "1,2,3,nan", "1_0,0,20,10", "-100, 40, -90, 50"],
)
def test_bounding_box_malformed_returns_422(app, bbox):
    """Malformed bounding_box values are rejected with 422."""
    response = app.get(
        "/xarray/info",
        params={
            "collection_concept_id": "C1-X",
            "bounding_box": bbox,
            "variables": "v",
            "temporal": "2024-01-01",
        },
    )
    assert response.status_code == 422


@pytest.mark.parametrize("bbox", ["-100,40,-90,50", ""])
def test_bounding_box_valid_returns_200(app, bbox):
    """A well-formed or empty bounding_box is accepted and returns 200."""
    response = app.get(
        "/xarray/info",
        params={
            "collection_concept_id": "C1-X",
            "bounding_box": bbox,
            "variables": "v",
            "temporal": "2024-01-01",
        },
    )
    assert response.status_code == 200


def test_timeseries_non_finite_bounds_returns_422(app):
    """A timeseries request with minx=nan is rejected with 422."""
    response = app.get(
        "/timeseries",
        params={
            "collection_concept_id": "C1-X",
            "temporal": "2024-01-01T00:00:00Z/2024-01-02T00:00:00Z",
            "minx": "nan",
            "miny": "0",
            "maxx": "1",
            "maxy": "1",
        },
    )
    assert response.status_code == 422


@pytest.mark.parametrize(
    ("error", "status"),
    [(ReadTimeout, 504), (ConnectError, 502)],
    ids=["timeout", "outage"],
)
def test_cmr_failure_is_a_gateway_error(client_for, error, status):
    """A CMR search that fails returns a gateway error, not a 500.

    One that times out returns a 504 (Gateway Timeout), and one that fails on CMR's
    side returns a 502 (Bad Gateway). A 500 would send whoever investigates to
    titiler-cmr, although CMR is the one that failed.
    """

    def fail(request):
        raise error("CMR failed", request=request)

    response = client_for(MockTransport(fail)).get(
        "/bbox/-100,40,-90,50/granules",
        params={"collection_concept_id": "C123-PROV"},
    )

    assert response.status_code == status


@pytest.mark.parametrize("items_limit", ["0", "-1"])
def test_items_limit_below_one_returns_422(app, items_limit):
    """An items_limit below 1 is rejected with 422 instead of reading no granules."""
    response = app.get(
        "/bbox/-100,40,-90,50/granules",
        params={"collection_concept_id": "C123-PROV", "items_limit": items_limit},
    )
    assert response.status_code == 422
    assert "items_limit" in response.text
