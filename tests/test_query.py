"""Tests for titiler.cmr.query functions."""

import pytest
import shapely
import shapely.geometry
from fastapi import HTTPException
from geojson_pydantic.geometries import Point, Polygon
from httpx2 import (
    Client,
    ConnectError,
    ConnectTimeout,
    LocalProtocolError,
    MockTransport,
    PoolTimeout,
    ReadError,
    ReadTimeout,
    RemoteProtocolError,
    Response,
    WriteTimeout,
)

from titiler.cmr.errors import CMROutage, CMRQueryTimeout
from titiler.cmr.models import Granule, GranuleSearch, GranuleSpatialExtent
from titiler.cmr.query import (
    _cmr_numbers,
    _combine_bbox_and_geometry,
    _geometry_to_cmr_params,
    _is_fully_covered,
    get_collection,
    get_granules,
)


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        ((0.00001,), "0.00001"),
        ((-0.00001,), "-0.00001"),
        ((12.345, -67.89), "12.345,-67.89"),
        ((12, -67), "12,-67"),
        ((0,), "0"),
        ((0.0,), "0.0"),
    ],
)
def test_cmr_numbers_uses_plain_decimal(values, expected):
    """Format integer and decimal values without exponent notation."""
    result = _cmr_numbers(*values)
    assert result == expected
    assert "e" not in result.lower()


def test_geometry_to_cmr_point_formats_coordinates():
    """Format point coordinates as plain decimals for CMR."""
    point = Point(type="Point", coordinates=(0.00001, -0.00001))
    assert _geometry_to_cmr_params(point) == {"point": "0.00001,-0.00001"}


def test_geometry_to_cmr_bbox_formats_bounds():
    """Format geometry bounds as plain decimals for CMR."""
    polygon = Polygon(
        type="Polygon",
        coordinates=[
            [
                [0.00001, -0.00001],
                [1, -0.00001],
                [1, 1],
                [0.00001, 1],
                [0.00001, -0.00001],
            ]
        ],
    )
    assert _geometry_to_cmr_params(polygon) == {
        "bounding_box": "0.00001,-0.00001,1.0,1.0"
    }


def test_combine_bbox_and_geometry_formats_intersection():
    """Format the intersected bounding box as plain decimals."""
    polygon = Polygon(
        type="Polygon",
        coordinates=[[[0.00001, 0], [1, 0], [1, 1], [0.00001, 1], [0.00001, 0]]],
    )
    assert _combine_bbox_and_geometry("0,0,1,1", polygon) == "0.00001,0.0,1.0,1.0"


def _make_granule(minx: float, miny: float, maxx: float, maxy: float) -> Granule:
    """Build a minimal Granule with a bounding-rectangle geometry."""
    return Granule(
        id="test-id",
        granule_ur="test-granule-ur",
        collection_concept_id="TEST_COLLECTION",
        related_urls=[],
        spatial_extent=GranuleSpatialExtent(
            **{
                "HorizontalSpatialDomain": {
                    "Geometry": {
                        "BoundingRectangles": [
                            {
                                "WestBoundingCoordinate": minx,
                                "EastBoundingCoordinate": maxx,
                                "NorthBoundingCoordinate": maxy,
                                "SouthBoundingCoordinate": miny,
                            }
                        ]
                    }
                }
            }
        ),
    )


class TestIsFullyCovered:
    """Tests for _is_fully_covered."""

    def test_no_search_shape_returns_false(self):
        """When search_shape is None, always returns False."""
        granule = _make_granule(0, 0, 1, 1)
        covered = shapely.GeometryCollection()
        done, _ = _is_fully_covered(granule, None, covered)
        assert not done

    def test_no_granule_geometry_returns_false(self):
        """When granule has no geometry, returns False."""
        granule = Granule(
            id="test-id",
            granule_ur="test-granule-ur",
            collection_concept_id="TEST_COLLECTION",
            related_urls=[],
        )
        search_shape = shapely.geometry.box(0, 0, 1, 1)
        covered = shapely.GeometryCollection()
        done, _ = _is_fully_covered(granule, search_shape, covered)
        assert not done

    def test_exact_coverage_returns_true(self):
        """Granule exactly matching the search shape returns done=True."""
        granule = _make_granule(0, 0, 1, 1)
        search_shape = shapely.geometry.box(0, 0, 1, 1)
        covered = shapely.GeometryCollection()
        done, _ = _is_fully_covered(granule, search_shape, covered)
        assert done

    def test_overshooting_granule_returns_true(self):
        """Granule polygon that overshoots all tile edges returns done=True."""
        granule = _make_granule(-0.1, -0.1, 1.1, 1.1)
        search_shape = shapely.geometry.box(0, 0, 1, 1)
        covered = shapely.GeometryCollection()
        done, _ = _is_fully_covered(granule, search_shape, covered)
        assert done

    def test_partial_coverage_returns_false(self):
        """Granule covering only part of the search shape returns done=False."""
        granule = _make_granule(0, 0, 0.5, 1)
        search_shape = shapely.geometry.box(0, 0, 1, 1)
        covered = shapely.GeometryCollection()
        done, _ = _is_fully_covered(granule, search_shape, covered)
        assert not done

    def test_slight_overshoot_without_tolerance_returns_true(self):
        """Polygon barely over the tile edge returns True without tolerance."""
        # CMR polygon overshoots right edge by 0.001 — declares coverage, but
        # actual raster data may not reach the tile edge (overshoot ≠ data).
        granule = _make_granule(0, 0, 1.001, 1)
        search_shape = shapely.geometry.box(0, 0, 1, 1)
        covered = shapely.GeometryCollection()
        done, _ = _is_fully_covered(
            granule, search_shape, covered, coverage_tolerance=0.0
        )
        assert done

    def test_slight_overshoot_with_tolerance_returns_false(self):
        """With tolerance, a barely-overshooting polygon is not enough — fetch more.

        The tolerance requires the coverage to extend well beyond the tile edge
        before declaring full coverage, compensating for CMR polygon overshoot
        relative to actual raster data.
        """
        granule = _make_granule(0, 0, 1.001, 1)
        search_shape = shapely.geometry.box(0, 0, 1, 1)
        covered = shapely.GeometryCollection()
        done, _ = _is_fully_covered(
            granule, search_shape, covered, coverage_tolerance=0.01
        )
        assert not done

    def test_large_overshoot_with_tolerance_returns_true(self):
        """When coverage extends well beyond the tile, tolerance is satisfied."""
        granule = _make_granule(-0.1, -0.1, 1.1, 1.1)
        search_shape = shapely.geometry.box(0, 0, 1, 1)
        covered = shapely.GeometryCollection()
        done, _ = _is_fully_covered(
            granule, search_shape, covered, coverage_tolerance=0.01
        )
        assert done

    def test_covered_geometry_accumulates(self):
        """covered geometry is updated to include the new granule's area."""
        granule = _make_granule(0, 0, 0.5, 1)
        search_shape = shapely.geometry.box(0, 0, 1, 1)
        covered = shapely.GeometryCollection()
        _, covered = _is_fully_covered(granule, search_shape, covered)
        assert not covered.is_empty
        assert covered.area > 0


def _make_umm_item(
    granule_id: str,
    minx: float,
    miny: float,
    maxx: float,
    maxy: float,
) -> dict:
    """Build a minimal UMM JSON item dict with a bounding-rectangle geometry."""
    return {
        "meta": {
            "concept-id": granule_id,
            "native-id": f"granule-ur-{granule_id}",
            "collection-concept-id": "TEST_COLLECTION",
        },
        "umm": {
            "SpatialExtent": {
                "HorizontalSpatialDomain": {
                    "Geometry": {
                        "BoundingRectangles": [
                            {
                                "WestBoundingCoordinate": minx,
                                "EastBoundingCoordinate": maxx,
                                "NorthBoundingCoordinate": maxy,
                                "SouthBoundingCoordinate": miny,
                            }
                        ]
                    }
                }
            }
        },
    }


def _make_umm_item_no_geometry(granule_id: str) -> dict:
    """Build a minimal UMM JSON item dict with no spatial extent."""
    return {
        "meta": {
            "concept-id": granule_id,
            "native-id": f"granule-ur-{granule_id}",
            "collection-concept-id": "TEST_COLLECTION",
        },
        "umm": {},
    }


def _mock_client(items: list[dict]) -> Client:
    """Return a Client whose granules request returns one CMR page.

    The response has no cmr-search-after header, so get_granules stops after it.
    """
    return Client(
        transport=MockTransport(
            lambda request: Response(200, json={"hits": len(items), "items": items})
        )
    )


class TestGetGranulesSkipcovered:
    """Tests for get_granules skipcovered behaviour."""

    def test_duplicate_geometry_skipped(self):
        """Second granule with identical bbox is skipped when skipcovered=True."""
        client = _mock_client(
            [_make_umm_item("G1", 0, 0, 1, 1), _make_umm_item("G2", 0, 0, 1, 1)]
        )
        results = list(get_granules(GranuleSearch(), client, skipcovered=True))

        assert len(results) == 1
        assert results[0].id == "G1"

    def test_skipcovered_false_yields_all(self):
        """Duplicate geometries are not filtered when skipcovered=False (default)."""
        client = _mock_client(
            [_make_umm_item("G1", 0, 0, 1, 1), _make_umm_item("G2", 0, 0, 1, 1)]
        )
        results = list(get_granules(GranuleSearch(), client))

        assert len(results) == 2

    def test_distinct_geometries_both_yielded(self):
        """Granules with different geometries are both yielded when skipcovered=True."""
        client = _mock_client(
            [_make_umm_item("G1", 0, 0, 1, 1), _make_umm_item("G2", 1, 0, 2, 1)]
        )
        results = list(get_granules(GranuleSearch(), client, skipcovered=True))

        assert len(results) == 2

    def test_no_geometry_always_yielded(self):
        """Granules with no geometry are never skipped even when skipcovered=True."""
        client = _mock_client(
            [_make_umm_item_no_geometry("G1"), _make_umm_item_no_geometry("G2")]
        )
        results = list(get_granules(GranuleSearch(), client, skipcovered=True))

        assert len(results) == 2

    def test_third_duplicate_also_skipped(self):
        """All subsequent granules matching the first geometry are skipped."""
        client = _mock_client(
            [
                _make_umm_item("G1", 0, 0, 1, 1),
                _make_umm_item("G2", 0, 0, 1, 1),
                _make_umm_item("G3", 0, 0, 1, 1),
            ]
        )
        results = list(get_granules(GranuleSearch(), client, skipcovered=True))

        assert len(results) == 1
        assert results[0].id == "G1"


def _paging_client(
    items: list[dict], page_sizes: list[int], hits: int | None = None
) -> Client:
    """Return a Client that serves items in pages, as CMR does.

    Each request's page_size is appended to page_sizes. Like CMR, a response
    that returns granules sends cmr-search-after, even when it returns the last
    of them, and a response that returns none does not. Every response reports
    hits, or the number of items when hits is None.
    """

    def handler(request):
        page_size = int(request.url.params["page_size"])
        page_sizes.append(page_size)
        start = int(request.headers.get("cmr-search-after", 0))
        page = items[start : start + page_size]
        headers = {"cmr-search-after": str(start + len(page))} if page else {}

        return Response(
            200,
            headers=headers,
            json={"hits": len(items) if hits is None else hits, "items": page},
        )

    return Client(transport=MockTransport(handler))


class TestGetGranulesRequests:
    """Tests for the CMR requests that get_granules sends."""

    @pytest.mark.parametrize(
        ("hits", "kwargs", "expected_page_sizes"),
        [
            (11, {}, [100]),
            (50, {"limit": 10}, [10]),
            (250, {"limit": 1000}, [100, 200]),
            (250, {"page_size": 50, "limit": 1000}, [50, 100, 200]),
            (2500, {"limit": 1000}, [100, 200, 400, 300]),
            (6000, {"page_size": 1500, "limit": 6000}, [1500, 2000, 2000, 500]),
            (2500, {"page_size": 2500, "limit": 3000}, [2000, 1000]),
        ],
    )
    def test_later_requests_double(self, hits, kwargs, expected_page_sizes):
        """Each request after the first asks for twice as many granules as the one
        before, up to the rest of the limit and CMR's maximum of 2000, and none
        follows the last granule.

        CMR refuses a request for more than 2000 with an HTTP 400 response.
        Asking for the same number each time sends a search that reads every
        granule many requests one after another, and asking for the whole rest
        of the limit makes a search that stops once its granules cover the
        geometry fetch many granules that it does not use. Asking again after
        the last granule sends a request that the search does not need.
        """
        page_sizes: list[int] = []
        client = _paging_client(
            [_make_umm_item_no_geometry(f"G{i}") for i in range(hits)], page_sizes
        )

        results = list(get_granules(GranuleSearch(), client, **kwargs))

        assert len(results) == min(hits, kwargs.get("limit", 100))
        assert page_sizes == expected_page_sizes

    def test_skipped_duplicates_count_toward_cmr_hits(self):
        """A search that skips duplicate geometries stops once it has received
        every granule CMR matched.

        Counting only the granules it yields would send one more request.
        """
        page_sizes: list[int] = []
        client = _paging_client(
            [
                _make_umm_item("G1", 0, 0, 1, 1),
                _make_umm_item("G2", 0, 0, 1, 1),
                _make_umm_item("G3", 1, 0, 2, 1),
            ],
            page_sizes,
        )

        results = list(get_granules(GranuleSearch(), client, skipcovered=True))

        assert [granule.id for granule in results] == ["G1", "G3"]
        assert page_sizes == [100]

    def test_skipcovered_search_reads_every_distinct_granule(self):
        """A search that skips duplicate geometries, but finds none, reads every
        granule CMR matched.

        Counting a granule twice would end the search before its last granules.
        """
        page_sizes: list[int] = []
        client = _paging_client(
            [_make_umm_item(f"G{i}", i, 0, i + 1, 1) for i in range(150)],
            page_sizes,
        )

        results = list(
            get_granules(GranuleSearch(), client, limit=1000, skipcovered=True)
        )

        assert len(results) == 150
        assert page_sizes == [100, 200]

    def test_skipped_duplicates_do_not_use_up_the_limit(self):
        """After a page with duplicate geometries, the next request asks for the
        granules still needed to reach the limit.

        Counting skipped duplicates against the limit would ask for none, and the
        search would return fewer granules than its limit allows.
        """
        page_sizes: list[int] = []
        client = _paging_client(
            [
                _make_umm_item("G1", 0, 0, 1, 1),
                _make_umm_item("G2", 0, 0, 1, 1),
                _make_umm_item("G3", 1, 0, 2, 1),
                _make_umm_item("G4", 2, 0, 3, 1),
            ],
            page_sizes,
        )

        results = list(get_granules(GranuleSearch(), client, limit=3, skipcovered=True))

        assert [granule.id for granule in results] == ["G1", "G3", "G4"]
        assert page_sizes == [3, 1]

    def test_search_ends_when_cmr_sends_no_search_after(self):
        """A search ends at a response without cmr-search-after, even when CMR's
        hits counts more granules than CMR returned.

        CMR's hits can count granules that were deleted while the search ran.
        Without this stop, the search would keep asking CMR for granules that it
        no longer has.
        """
        page_sizes: list[int] = []
        client = _paging_client(
            [_make_umm_item_no_geometry(f"G{i}") for i in range(250)],
            page_sizes,
            hits=300,
        )

        results = list(get_granules(GranuleSearch(), client, limit=1000))

        assert len(results) == 250
        assert page_sizes == [100, 200, 400]


class TestCMRQueryTimeout:
    """Tests that a CMR timeout is re-raised as CMRQueryTimeout."""

    @pytest.mark.parametrize("error", [ConnectTimeout, ReadTimeout, WriteTimeout])
    def test_get_granules_raises_on_timeout(self, error):
        """get_granules raises CMRQueryTimeout when the CMR request times out."""

        def handler(request):
            raise error("timed out", request=request)

        client = Client(transport=MockTransport(handler), timeout=20.0)

        with pytest.raises(
            CMRQueryTimeout,
            match=r"CMR search timed out after 20\.0 seconds for /granules",
        ):
            list(get_granules(GranuleSearch(), client))


class TestCMRErrorResponses:
    """Tests that CMR error responses become clear errors for the client."""

    @pytest.mark.parametrize("error", [PoolTimeout, LocalProtocolError])
    def test_own_failure_is_not_reported_as_cmr_failure(self, error):
        """A failure on titiler-cmr's side escapes as a 500, not as CMR's.

        A full connection pool or a malformed request header is titiler-cmr's
        own fault, so a 502 or 504 would send whoever investigates to look at
        CMR.
        """

        def handler(request):
            raise error("own failure", request=request)

        client = Client(transport=MockTransport(handler))

        with pytest.raises(error):
            list(get_granules(GranuleSearch(), client))

    def test_get_granules_raises_on_redirect(self):
        """get_granules raises CMROutage when CMR answers with a redirect."""
        client = Client(transport=MockTransport(lambda request: Response(301)))

        with pytest.raises(
            CMROutage,
            match=r"CMR search failed with 301 \(Moved Permanently\) for /granules",
        ):
            list(get_granules(GranuleSearch(), client))

    def test_get_granules_raises_on_body_that_is_not_json(self):
        """get_granules raises CMROutage when a 200's body is not JSON."""
        client = Client(
            transport=MockTransport(
                lambda request: Response(200, text="<html>maintenance</html>")
            )
        )

        with pytest.raises(
            CMROutage, match="CMR search returned an unreadable response for /granules"
        ):
            list(get_granules(GranuleSearch(), client))

    def test_get_collection_raises_on_body_of_wrong_shape(self):
        """get_collection raises CMROutage when a 200's JSON is not a search result."""
        client = Client(
            transport=MockTransport(lambda request: Response(200, json={"hits": 1}))
        )

        with pytest.raises(
            CMROutage,
            match="CMR search returned an unreadable response for /collections",
        ):
            get_collection("C1234-PROVIDER", client)

    @pytest.mark.parametrize(
        "body",
        ['{"errors": "bad param"}', '{"errors": []}', "<html>Bad Request</html>"],
        ids=["errors-string", "errors-empty", "not-json"],
    )
    def test_4xx_without_cmr_messages_keeps_body_as_detail(self, body):
        """A CMR 4xx whose body lacks a non-empty errors list keeps it as detail."""
        client = Client(
            transport=MockTransport(lambda request: Response(400, text=body))
        )

        with pytest.raises(HTTPException) as exc_info:
            get_collection("C1234-PROVIDER", client)

        assert exc_info.value.status_code == 400
        assert exc_info.value.detail == body

    def test_429_is_retried_after_retry_after(self, monkeypatch):
        """A 429 from CMR's search proxy is retried once, after its Retry-After."""
        sleeps = []
        monkeypatch.setattr("titiler.cmr.query.time.sleep", sleeps.append)
        responses = iter(
            [
                Response(429, headers={"Retry-After": "5"}, json={"errors": ["busy"]}),
                Response(200, json={"hits": 0, "items": []}),
            ]
        )
        requests = []

        def handler(request):
            requests.append(request)
            return next(responses)

        client = Client(transport=MockTransport(handler))

        # The retry's empty result reaches get_collection, which reports a 404.
        with pytest.raises(HTTPException) as exc_info:
            get_collection("C1234-PROVIDER", client)

        assert exc_info.value.status_code == 404
        assert len(requests) == 2
        assert sleeps == [5]

    def test_second_429_is_returned_with_retry_after(self, monkeypatch):
        """When the retry also gets a 429, the caller gets a 429 with CMR's Retry-After."""
        sleeps = []
        monkeypatch.setattr("titiler.cmr.query.time.sleep", sleeps.append)
        client = Client(
            transport=MockTransport(
                lambda request: Response(
                    429, headers={"Retry-After": "10"}, json={"errors": ["busy"]}
                )
            )
        )

        with pytest.raises(HTTPException) as exc_info:
            get_collection("C1234-PROVIDER", client)

        assert exc_info.value.status_code == 429
        assert exc_info.value.headers == {"Retry-After": "10"}
        assert sleeps == [10]

    @pytest.mark.parametrize("error", [ConnectError, RemoteProtocolError])
    def test_get_granules_raises_on_connection_failure(self, error):
        """get_granules raises CMROutage when CMR cannot be reached."""

        def handler(request):
            raise error("connection failed", request=request)

        client = Client(transport=MockTransport(handler))

        with pytest.raises(
            CMROutage, match="CMR search failed: connection failed for /granules"
        ):
            list(get_granules(GranuleSearch(), client))

    def test_connection_failure_without_a_message_reports_its_type(self):
        """A connection failure that httpx leaves without a message reports its type."""

        def handler(request):
            raise ReadError("", request=request)

        client = Client(transport=MockTransport(handler))

        with pytest.raises(
            CMROutage, match="CMR search failed: ReadError for /granules"
        ):
            list(get_granules(GranuleSearch(), client))

    def test_get_granules_raises_on_corrupt_response_body(self):
        """get_granules raises CMROutage when CMR's gzip body cannot be decoded."""
        client = Client(
            transport=MockTransport(
                lambda request: Response(
                    200, headers={"Content-Encoding": "gzip"}, content=b"not gzip"
                )
            )
        )

        with pytest.raises(CMROutage, match="CMR search failed: .+ for /granules"):
            list(get_granules(GranuleSearch(), client))

    def test_get_granules_raises_on_server_error(self):
        """get_granules raises CMROutage when CMR returns a 5xx."""
        client = Client(transport=MockTransport(lambda request: Response(503)))

        with pytest.raises(
            CMROutage,
            match=r"CMR search failed with 503 \(Service Unavailable\) for /granules",
        ):
            list(get_granules(GranuleSearch(), client))

    def test_get_collection_raises_on_server_error(self):
        """get_collection raises CMROutage when CMR returns a 5xx."""
        client = Client(transport=MockTransport(lambda request: Response(503)))

        with pytest.raises(
            CMROutage,
            match=r"CMR search failed with 503 \(Service Unavailable\) for /collections",
        ):
            get_collection("C1234-PROVIDER", client)

    def test_get_granules_reports_cmr_messages_as_text(self):
        """A CMR 4xx keeps its status, with CMR's messages as plain text."""
        client = Client(
            transport=MockTransport(
                lambda request: Response(
                    400,
                    json={
                        "errors": [
                            "Parameter [baz] was not recognized.",
                            "Parameter [foo] was not recognized.",
                        ]
                    },
                )
            )
        )

        with pytest.raises(HTTPException) as exc_info:
            list(get_granules(GranuleSearch(), client))

        assert exc_info.value.status_code == 400
        assert exc_info.value.detail == (
            "Parameter [baz] was not recognized.; Parameter [foo] was not recognized."
        )
