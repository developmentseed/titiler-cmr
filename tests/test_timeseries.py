"""Test timeseries module"""

import asyncio
import json
import threading
from collections.abc import Callable
from datetime import datetime
from typing import Any
from unittest.mock import MagicMock
from urllib.parse import parse_qs, urlparse

import numpy
import pytest
from fastapi import FastAPI, HTTPException
from fastapi.routing import APIRoute
from freezegun import freeze_time
from httpx2 import ASGITransport, AsyncClient, Client, MockTransport, Response, Timeout
from pydantic import TypeAdapter
from rio_tiler.models import ImageData
from starlette.applications import Starlette
from starlette.requests import Request

from titiler.cmr.main import rasterio as rasterio_factory
from titiler.cmr.models import GranuleSearch
from titiler.cmr.query import CMR_GRANULE_SEARCH_API
from titiler.cmr.timeseries import (
    TemporalMode,
    TimeseriesParams,
    _combine_statistics,
    _timestep_request,
    build_request_urls,
    generate_datetime_ranges,
    timeseries_cmr_query,
    timestep_client,
)


def test_generate_datetime_ranges():
    """Test datetime ranges"""
    start = datetime(2023, 1, 1)
    end = datetime(2023, 12, 31, 23, 59, 59)

    # Test yearly ranges
    yearly_ranges = generate_datetime_ranges(start, end, "P1Y")
    assert len(yearly_ranges) == 1
    assert yearly_ranges[0] == (
        datetime(2023, 1, 1),
        datetime(2023, 12, 31, 23, 59, 59),
    )

    # Test monthly ranges
    monthly_ranges = generate_datetime_ranges(start, end, "P1M")
    assert len(monthly_ranges) == 12
    assert monthly_ranges[0] == (
        datetime(2023, 1, 1),
        datetime(2023, 1, 31, 23, 59, 59),
    )
    assert monthly_ranges[-1] == (
        datetime(2023, 12, 1),
        datetime(2023, 12, 31, 23, 59, 59),
    )

    # Test daily ranges
    daily_ranges = generate_datetime_ranges(
        start, datetime(2023, 1, 5, 23, 59, 59), "P1D"
    )
    assert len(daily_ranges) == 5
    assert daily_ranges[0] == (datetime(2023, 1, 1), datetime(2023, 1, 1, 23, 59, 59))
    assert daily_ranges[-1] == (datetime(2023, 1, 5), datetime(2023, 1, 5, 23, 59, 59))

    # Test hourly ranges
    hourly_ranges = generate_datetime_ranges(start, datetime(2023, 1, 1, 5), "PT1H")
    assert len(hourly_ranges) == 5
    assert hourly_ranges[0] == (
        datetime(2023, 1, 1, 0),
        datetime(2023, 1, 1, 0, 59, 59),
    )
    assert hourly_ranges[-1] == (datetime(2023, 1, 1, 4), datetime(2023, 1, 1, 5))

    # Test when start and end are the same
    same_time_ranges = generate_datetime_ranges(start, start, "P1D")
    assert len(same_time_ranges) == 1
    assert same_time_ranges[0] == (start, start)

    # Test when step is larger than the range
    large_step_ranges = generate_datetime_ranges(start, datetime(2023, 1, 2), "P1Y")
    assert len(large_step_ranges) == 1
    assert large_step_ranges[0] == (start, datetime(2023, 1, 2))

    # Test point-in-time mode
    exact_end_datetime = datetime(2023, 5, 1)
    exact_ranges = generate_datetime_ranges(
        start, exact_end_datetime, "P1M", temporal_mode=TemporalMode.point
    )
    assert len(exact_ranges) == 5
    assert exact_ranges[-1] == (exact_end_datetime,)

    exact_end_datetime = datetime(2023, 10, 25)
    exact_ranges = generate_datetime_ranges(
        start, exact_end_datetime, "P1W", temporal_mode=TemporalMode.point
    )
    assert len(exact_ranges) == 43


def test_generate_datetime_ranges_edge_cases():
    """Test datetime edge cases"""
    start = datetime(2023, 1, 1)
    end = datetime(2023, 12, 31, 23, 59, 59)

    # Test with a very small step
    small_step_ranges = generate_datetime_ranges(
        start, datetime(2023, 1, 1, 0, 0, 1, 999999), "PT1S"
    )
    assert len(small_step_ranges) == 2
    assert small_step_ranges[0] == (
        datetime(2023, 1, 1, 0, 0, 0),
        datetime(2023, 1, 1, 0, 0, 0, 999999),
    )
    assert small_step_ranges[1] == (
        datetime(2023, 1, 1, 0, 0, 1),
        datetime(2023, 1, 1, 0, 0, 1, 999999),
    )

    # Test with a step that doesn't divide evenly into the range
    uneven_ranges = generate_datetime_ranges(start, datetime(2023, 1, 11), "P3D")
    assert len(uneven_ranges) == 4
    assert uneven_ranges[-1] == (
        datetime(2023, 1, 10),
        datetime(2023, 1, 11),
    )

    # Test with a very large step
    large_step_ranges = generate_datetime_ranges(start, end, "P10Y")
    assert len(large_step_ranges) == 1
    assert large_step_ranges[0] == (start, end)


def test_generate_datetime_ranges_small_timesteps():
    """Test small datetime steps"""
    start = datetime(2023, 1, 1, 0, 0, 0)

    # Test with 1-second step
    one_second_ranges = generate_datetime_ranges(
        start, datetime(2023, 1, 1, 0, 0, 1, 999999), "PT1S"
    )
    assert len(one_second_ranges) == 2
    assert one_second_ranges[0] == (
        datetime(2023, 1, 1, 0, 0, 0),
        datetime(2023, 1, 1, 0, 0, 0, 999999),  # 999000 microseconds = 999 milliseconds
    )
    assert one_second_ranges[1] == (
        datetime(2023, 1, 1, 0, 0, 1),
        datetime(2023, 1, 1, 0, 0, 1, 999999),
    )

    # Test with 500-millisecond step
    half_second_ranges = generate_datetime_ranges(
        start, datetime(2023, 1, 1, 0, 0, 1), "PT0.5S"
    )
    assert len(half_second_ranges) == 2
    assert half_second_ranges[0] == (
        datetime(2023, 1, 1, 0, 0, 0),
        datetime(2023, 1, 1, 0, 0, 0, 499999),  # 499000 microseconds = 499 milliseconds
    )
    assert half_second_ranges[1] == (
        datetime(2023, 1, 1, 0, 0, 0, 500000),  # 500000 microseconds = 500 milliseconds
        datetime(2023, 1, 1, 0, 0, 1),
    )

    # Test with larger step to ensure it still subtracts 1 second
    larger_step_ranges = generate_datetime_ranges(
        start, datetime(2023, 1, 1, 0, 1, 0), "PT30S"
    )
    assert len(larger_step_ranges) == 2
    assert larger_step_ranges[0] == (
        datetime(2023, 1, 1, 0, 0, 0),
        datetime(2023, 1, 1, 0, 0, 29),  # Still subtracting 1 second
    )


def test_timeseries_query(
    xarray_query_params: Callable[..., dict[str, str]],
    arctic_bounds: tuple[float, float, float, float],
) -> None:
    """Test timeseries_query (step-based, no CMR calls needed)"""
    start_temporal, end_temporal = xarray_query_params()["temporal"].split("/")
    mock_request = MagicMock()

    query = timeseries_cmr_query(
        request=mock_request,
        granule_search=GranuleSearch(
            collection_concept_id=xarray_query_params()["collection_concept_id"],
            temporal=xarray_query_params()["temporal"],
        ),
        timeseries_params=TimeseriesParams(
            temporal=xarray_query_params()["temporal"],
            step="P1D",
        ),
    )
    assert len(query) == 1

    query = timeseries_cmr_query(
        request=mock_request,
        granule_search=GranuleSearch(
            collection_concept_id=xarray_query_params()["collection_concept_id"],
            temporal=xarray_query_params()["temporal"],
        ),
        timeseries_params=TimeseriesParams(
            temporal=xarray_query_params()["temporal"],
            step="PT1H",
        ),
    )
    assert len(query) == 24

    query = timeseries_cmr_query(
        request=mock_request,
        granule_search=GranuleSearch(
            collection_concept_id=xarray_query_params()["collection_concept_id"],
        ),
        timeseries_params=TimeseriesParams(
            temporal=f"{start_temporal}/2024-10-31T23:59:59Z",
            step="P1W",
        ),
    )
    assert len(query) == 3


def test_timeseries_query_formats_bbox_for_cmr() -> None:
    """The no-step timeseries CMR search uses plain decimal bbox coordinates."""
    sent: list[str] = []

    def cmr(request):
        sent.append(request.url.params["bounding_box"])
        return Response(200, json={"hits": 0, "items": []})

    app = Starlette()
    app.state.client = Client(transport=MockTransport(cmr))

    timeseries_cmr_query(
        request=Request({"type": "http", "app": app}),
        granule_search=GranuleSearch(collection_concept_id="C123"),
        timeseries_params=TimeseriesParams(
            temporal="2024-01-01T00:00:00Z/2024-01-02T00:00:00Z"
        ),
        minx=0.00001,
        miny=-0.00001,
        maxx=1.0,
        maxy=1.0,
    )

    assert sent == ["0.00001,-0.00001,1.0,1.0"]


def test_timeseries_query_steps_keep_granule_search() -> None:
    """Each step's search keeps every granule-search parameter of the request."""
    granule_search = GranuleSearch(
        collection_concept_id="C123",
        granule_ur="G1",
        temporal="2024-06-01T00:00:00Z/2024-06-02T00:00:00Z",
        cloud_cover="0,50",
        bounding_box="-10,-10,10,10",
        sort_key=["-start_date"],
        orbit_number=2512,
        attribute=["string,CompositingPeriod,Daily"],
    )

    query = timeseries_cmr_query(
        request=Request({"type": "http", "app": Starlette()}),
        granule_search=granule_search,
        timeseries_params=TimeseriesParams(
            temporal="2024-06-01T00:00:00Z/2024-06-02T00:00:00Z",
            step="P1D",
            temporal_mode=TemporalMode.point,
        ),
    )

    # Each step keeps every other parameter, and its temporal is the step's
    # datetime as a closed interval.
    assert query == [
        GranuleSearch(
            collection_concept_id="C123",
            granule_ur="G1",
            temporal="2024-06-01T00:00:00+00:00/2024-06-01T00:00:00+00:00",
            cloud_cover="0,50",
            bounding_box="-10,-10,10,10",
            sort_key=["-start_date"],
            orbit_number=2512,
            attribute=["string,CompositingPeriod,Daily"],
        ),
        GranuleSearch(
            collection_concept_id="C123",
            granule_ur="G1",
            temporal="2024-06-02T00:00:00+00:00/2024-06-02T00:00:00+00:00",
            cloud_cover="0,50",
            bounding_box="-10,-10,10,10",
            sort_key=["-start_date"],
            orbit_number=2512,
            attribute=["string,CompositingPeriod,Daily"],
        ),
    ]


def test_timeseries_query_no_step_search_keeps_filters() -> None:
    """The search that finds the timesteps applies the request's filters."""
    sent = []

    def cmr(request):
        sent.append(request.url.params)
        return Response(200, json={"hits": 0, "items": []})

    app = Starlette()
    app.state.client = Client(transport=MockTransport(cmr))

    timeseries_cmr_query(
        request=Request({"type": "http", "app": app}),
        granule_search=GranuleSearch(
            collection_concept_id="C123",
            granule_ur="G1",
            cloud_cover="0,50",
            sort_key=["-start_date"],
            orbit_number=2512,
            attribute=[
                "string,CompositingPeriod,Daily",
                "string,SpatialResolution,4km",
            ],
        ),
        timeseries_params=TimeseriesParams(
            temporal="2024-06-01T00:00:00Z/2024-06-05T23:59:59Z"
        ),
    )

    [params] = sent
    assert params["granule_ur"] == "G1"
    assert params["cloud_cover"] == "0,50"
    assert params["orbit_number"] == "2512"
    assert params.get_list("attribute[]") == [
        "string,CompositingPeriod,Daily",
        "string,SpatialResolution,4km",
    ]
    # sort_key only chooses among granules within a step, so it stays out of the
    # search that finds the timesteps.
    assert "sort_key[]" not in params


def test_timeseries_query_no_step_keeps_steps_within_temporal() -> None:
    """Without step, a granule whose midpoint is outside temporal makes no step.

    CMR returns every granule that overlaps the range, so a daily granule that
    starts at 21:00 on the last day is returned too (issue #334).
    """

    def granule(n: int, start: str, end: str) -> dict[str, Any]:
        return {
            "meta": {
                "concept-id": f"G{n}-TEST",
                "native-id": f"granule-{n}",
                "collection-concept-id": "C123",
            },
            "umm": {
                "TemporalExtent": {
                    "RangeDateTime": {
                        "BeginningDateTime": start,
                        "EndingDateTime": end,
                    }
                }
            },
        }

    items = [
        # midpoint 2023-12-31T19:00, before the range
        granule(1, "2023-12-31T12:00:00Z", "2024-01-01T02:00:00Z"),
        granule(2, "2023-12-31T21:00:00Z", "2024-01-01T21:00:00Z"),
        granule(3, "2024-01-30T21:00:00Z", "2024-01-31T21:00:00Z"),
        # midpoint 2024-02-01T09:00, after the range
        granule(4, "2024-01-31T21:00:00Z", "2024-02-01T21:00:00Z"),
    ]

    def cmr(request):
        return Response(200, json={"hits": len(items), "items": items})

    app = Starlette()
    app.state.client = Client(transport=MockTransport(cmr))

    query = timeseries_cmr_query(
        request=Request({"type": "http", "app": app}),
        granule_search=GranuleSearch(collection_concept_id="C123"),
        timeseries_params=TimeseriesParams(
            temporal="2024-01-01T00:00:00Z/2024-01-31T23:59:59Z"
        ),
    )

    assert [q.temporal for q in query] == [
        "2024-01-01T09:00:00+00:00/2024-01-01T09:00:00+00:00",
        "2024-01-31T09:00:00+00:00/2024-01-31T09:00:00+00:00",
    ]


def test_timeseries_query_no_step_keeps_granule_covering_temporal() -> None:
    """Without step, a range inside one granule keeps that granule's step.

    The monthly granule's midpoint (January 16) is outside the range, but the
    granule is the range's only data, so dropping its step would return an empty
    timeseries.
    """
    items = [
        {
            "meta": {
                "concept-id": "G1-TEST",
                "native-id": "granule-1",
                "collection-concept-id": "C123",
            },
            "umm": {
                "TemporalExtent": {
                    "RangeDateTime": {
                        "BeginningDateTime": "2024-01-01T00:00:00Z",
                        "EndingDateTime": "2024-01-31T23:00:00Z",
                    }
                }
            },
        }
    ]

    def cmr(request):
        return Response(200, json={"hits": len(items), "items": items})

    app = Starlette()
    app.state.client = Client(transport=MockTransport(cmr))

    query = timeseries_cmr_query(
        request=Request({"type": "http", "app": app}),
        granule_search=GranuleSearch(collection_concept_id="C123"),
        timeseries_params=TimeseriesParams(
            temporal="2024-01-01T00:00:00Z/2024-01-10T23:59:59Z"
        ),
    )

    assert [q.temporal for q in query] == [
        "2024-01-16T11:30:00+00:00/2024-01-16T11:30:00+00:00"
    ]


def test_timeseries_query_no_step_reads_granule_time_without_offset_as_utc() -> None:
    """Without step, a granule time without a UTC offset is read as UTC.

    CMR reads such a time as UTC, and a time without an offset cannot be compared
    with the range's start and end, which have one.
    """
    items = [
        {
            "meta": {
                "concept-id": "G1-TEST",
                "native-id": "granule-1",
                "collection-concept-id": "C123",
            },
            "umm": {
                "TemporalExtent": {
                    "RangeDateTime": {
                        "BeginningDateTime": "2023-12-31T21:00:00.000",
                        "EndingDateTime": "2024-01-01T21:00:00.000",
                    }
                }
            },
        }
    ]

    def cmr(request):
        return Response(200, json={"hits": len(items), "items": items})

    app = Starlette()
    app.state.client = Client(transport=MockTransport(cmr))

    query = timeseries_cmr_query(
        request=Request({"type": "http", "app": app}),
        granule_search=GranuleSearch(collection_concept_id="C123"),
        timeseries_params=TimeseriesParams(
            temporal="2024-01-01T00:00:00Z/2024-01-31T23:59:59Z"
        ),
    )

    assert [q.temporal for q in query] == [
        "2024-01-01T09:00:00+00:00/2024-01-01T09:00:00+00:00"
    ]


def test_timeseries_query_no_step_single_date_time() -> None:
    """A granule that gives its time as a SingleDateTime adds a step."""
    times = [
        "2020-02-14T19:07:31.93400Z",
        "2020-02-21T19:13:50.24900Z",
        "2020-02-28T19:19:54.54100Z",
    ]
    items = [
        {
            "meta": {
                "concept-id": f"G{i}-LPCLOUD",
                "native-id": f"AST14DEM_{i}",
                "collection-concept-id": "C3306855744-LPCLOUD",
            },
            "umm": {"TemporalExtent": {"SingleDateTime": time}},
        }
        for i, time in enumerate(times)
    ]
    app = Starlette()
    app.state.client = Client(
        transport=MockTransport(
            lambda _: Response(200, json={"hits": len(items), "items": items})
        )
    )

    query = timeseries_cmr_query(
        request=Request({"type": "http", "app": app}),
        granule_search=GranuleSearch(collection_concept_id="C3306855744-LPCLOUD"),
        timeseries_params=TimeseriesParams(
            temporal="2020-02-01T00:00:00Z/2020-02-29T23:59:59Z"
        ),
    )

    assert [q.temporal for q in query] == [
        "2020-02-14T19:07:31.934000+00:00/2020-02-14T19:07:31.934000+00:00",
        "2020-02-21T19:13:50.249000+00:00/2020-02-21T19:13:50.249000+00:00",
        "2020-02-28T19:19:54.541000+00:00/2020-02-28T19:19:54.541000+00:00",
    ]


@pytest.mark.vcr
def test_timeseries_query_no_step(
    xarray_query_params: Callable[..., dict[str, str]],
    arctic_bounds: tuple[float, float, float, float],
) -> None:
    """Test timeseries_query when no step is given (CMR granule search path)"""
    mock_request = MagicMock()
    with Client(base_url=CMR_GRANULE_SEARCH_API) as client:
        mock_request.app.state.client = client

        # no step parameter will force a CMR query to get unique datetimes from available granules
        query = timeseries_cmr_query(
            request=mock_request,
            granule_search=GranuleSearch(
                collection_concept_id=xarray_query_params()["collection_concept_id"],
            ),
            timeseries_params=TimeseriesParams(
                temporal=xarray_query_params()["temporal"],
            ),
        )
        assert len(query) == 1

        # query CMR to get the actual timesteps from a geographically limited collection
        geographically_limited_concept_id = "C2623694361-GES_DISC"
        query = timeseries_cmr_query(
            request=mock_request,
            granule_search=GranuleSearch(
                collection_concept_id=geographically_limited_concept_id,
            ),
            timeseries_params=TimeseriesParams(
                temporal=xarray_query_params()["temporal"],
            ),
            minx=-100,
            miny=30,
            maxx=-90,
            maxy=40,
        )
        assert len(query) == 8

        # run a bbox query that returns no granules
        query = timeseries_cmr_query(
            request=mock_request,
            granule_search=GranuleSearch(
                collection_concept_id=geographically_limited_concept_id,
            ),
            timeseries_params=TimeseriesParams(
                temporal=xarray_query_params()["temporal"],
            ),
            minx=1,
            miny=1,
            maxx=1,
            maxy=1,
        )
        assert len(query) == 0


@freeze_time("2024-10-01T00:00:00Z")
def test_timeseries_query_unbounded_intervals(
    xarray_query_params: Callable[..., dict[str, str]],
    arctic_bounds: tuple[float, float, float, float],
) -> None:
    """Test unbounded intervals"""
    mock_request = MagicMock()

    # expect an error if an interval is provided with an unbounded start datetime
    with pytest.raises(HTTPException):
        timeseries_cmr_query(
            request=mock_request,
            granule_search=GranuleSearch(
                collection_concept_id=xarray_query_params()["collection_concept_id"],
            ),
            timeseries_params=TimeseriesParams(
                temporal="../2024-01-01T00:00:00Z",
                step="P1W",
            ),
        )

    unbounded_query = timeseries_cmr_query(
        request=mock_request,
        granule_search=GranuleSearch(
            collection_concept_id=xarray_query_params()["collection_concept_id"],
        ),
        timeseries_params=TimeseriesParams(
            temporal="2024-01-01T00:00:00Z/..",
            step="P1W",
        ),
    )

    assert len(unbounded_query) == 40


@freeze_time("2026-11-23T12:00:00Z")
@pytest.mark.parametrize(
    "temporal,with_offsets",
    [
        ("2026-11-20T00:00:00/..", "2026-11-20T00:00:00Z/.."),
        (
            "2026-11-20T00:00:00Z/2026-11-23T00:00:00",
            "2026-11-20T00:00:00Z/2026-11-23T00:00:00Z",
        ),
        (
            "2026-11-20T00:00:00/2026-11-23T00:00:00Z",
            "2026-11-20T00:00:00Z/2026-11-23T00:00:00Z",
        ),
    ],
)
def test_timeseries_query_step_datetime_without_offset(
    temporal: str, with_offsets: str
) -> None:
    """A datetime without a UTC offset is read as UTC, as CMR reads it (#356)."""

    def steps(temporal: str) -> list[str]:
        query = timeseries_cmr_query(
            request=MagicMock(),
            granule_search=GranuleSearch(collection_concept_id="C123"),
            timeseries_params=TimeseriesParams(temporal=temporal, step="P1D"),
        )
        return [q.temporal for q in query]

    result = steps(temporal)
    assert result[0] == "2026-11-20T00:00:00+00:00/2026-11-20T23:59:59+00:00"
    assert result == steps(with_offsets)


def test_timeseries_mixed_datetime(
    xarray_query_params: Callable[..., dict[str, str]],
    arctic_bounds: tuple[float, float, float, float],
) -> None:
    """Test comma-separated mixed points and intervals"""
    mixed_query = timeseries_cmr_query(
        request=MagicMock(),
        granule_search=GranuleSearch(
            collection_concept_id=xarray_query_params()["collection_concept_id"],
        ),
        timeseries_params=TimeseriesParams(
            temporal="2023-01-01T00:00:00Z,2024-01-01T00:00:00Z/2024-01-05T00:00:00Z",
            step="P1D",
            temporal_mode=TemporalMode.point,
        ),
    )
    assert len(mixed_query) == 6


def test_build_request_urls_no_duplicate_params() -> None:
    """GranuleSearch fields must not appear twice in sub-request URLs.

    When a caller passes e.g. ?collection_concept_id=C123&bounding_box=...
    those values end up in both the original request's query string AND in the
    GranuleSearch model objects.  build_request_urls must strip them from the
    pass-through params so they are not duplicated.
    """
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/rasterio/timeseries/statistics",
        "query_string": b"collection_concept_id=C123&temporal=2024-01-01T00:00:00Z/2024-06-01T00:00:00Z&step=P1M&max_size=512",
        "headers": [],
    }
    request = Request(scope)

    param_list = [
        GranuleSearch(
            collection_concept_id="C123",
            temporal="2024-01-01T00:00:00Z/2024-01-31T23:59:59Z",
        ),
        GranuleSearch(
            collection_concept_id="C123",
            temporal="2024-02-01T00:00:00Z/2024-02-29T23:59:59Z",
        ),
    ]

    urls = build_request_urls(
        base_url="http://testserver/rasterio/statistics",
        request=request,
        param_list=param_list,
    )

    for url in urls:
        parsed = parse_qs(urlparse(url).query)
        # Each GranuleSearch field must appear exactly once
        assert len(parsed.get("collection_concept_id", [])) == 1
        assert len(parsed.get("temporal", [])) == 1
        # Pass-through params unrelated to GranuleSearch must be preserved
        assert parsed.get("max_size") == ["512"]
        # Timeseries-only params must be stripped entirely
        assert "step" not in parsed

    # List fields (sort_key, attribute) must expand to repeated key=value pairs,
    # not be stringified as Python list literals like "['key1', 'key2']".
    scope_with_lists = {
        "type": "http",
        "method": "GET",
        "path": "/rasterio/timeseries/statistics",
        "query_string": b"collection_concept_id=C123&temporal=2024-01-01T00:00:00Z/2024-06-01T00:00:00Z&step=P1M",
        "headers": [],
    }
    request_with_lists = Request(scope_with_lists)
    param_list_with_sort = [
        GranuleSearch(
            collection_concept_id="C123",
            temporal="2024-01-01T00:00:00Z/2024-01-31T23:59:59Z",
            sort_key=["-start_date", "granule_ur"],
        ),
    ]
    urls_with_sort = build_request_urls(
        base_url="http://testserver/rasterio/statistics",
        request=request_with_lists,
        param_list=param_list_with_sort,
    )
    parsed_sort = parse_qs(urlparse(urls_with_sort[0]).query)
    assert parsed_sort["sort_key"] == ["-start_date", "granule_ur"]


def test_build_request_urls_multi_value_pass_through() -> None:
    """Repeated query params that are *not* GranuleSearch fields must survive unchanged."""
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/rasterio/timeseries/bbox/-100,40,-90,50.png",
        "query_string": b"collection_concept_id=C123&assets=B04&assets=B05&max_size=512&step=P1D",
        "headers": [],
    }
    request = Request(scope)
    param_list = [
        GranuleSearch(
            collection_concept_id="C123",
            temporal="2024-01-01T00:00:00Z/2024-01-01T23:59:59Z",
        ),
    ]

    urls = build_request_urls(
        base_url="http://testserver/rasterio/bbox/-100,40,-90,50.png",
        request=request,
        param_list=param_list,
    )
    parsed = parse_qs(urlparse(urls[0]).query)

    assert parsed["assets"] == ["B04", "B05"]
    assert parsed["max_size"] == ["512"]
    assert "step" not in parsed
    assert parsed["collection_concept_id"] == ["C123"]
    assert parsed["temporal"] == ["2024-01-01T00:00:00Z/2024-01-01T23:59:59Z"]


def _post_response(path: str, content: Any) -> Any:
    """Return the JSON that the rasterio POST route at path sends when its
    handler returns content.

    This lets a test check what a route does with a handler's result without
    calling the endpoint. Calling it would need CMR searches and granule reads.
    FastAPI processes a handler's result according to the route's
    response_model and response_model_exclude_none settings, and this helper
    applies those settings the same way.
    """
    route = next(
        route
        for route in rasterio_factory.router.routes
        if isinstance(route, APIRoute)
        and route.path == path
        and route.methods == {"POST"}
    )
    # Unlike Model.model_validate, TypeAdapter also accepts a union, such as
    # the /statistics response_model, which is a union of Feature and
    # FeatureCollection.
    adapter = TypeAdapter(route.response_model)

    return json.loads(
        adapter.dump_json(
            # Raises ValidationError when content does not match the
            # response_model, an error that FastAPI turns into a 500.
            adapter.validate_python(content),
            exclude_none=route.response_model_exclude_none,
        )
    )


def test_timeseries_statistics_response_model_preserves_empty_interval(mn_geojson):
    """/timeseries/statistics passes each interval's /statistics result through
    unchanged, even for an interval with no valid pixels.

    For such an interval, /statistics sends null for min, max, mean, and the
    other summary statistics, even though its BandStatistics type declares them
    as numbers. The /timeseries/statistics response_model declares each result
    as a plain dict instead, because reusing BandStatistics would reject the
    nulls and fail the whole series with a 500.

    The test applies the route's response settings with _post_response instead
    of calling the endpoint, so it does not need mocks. That is sufficient
    because the handler stores each interval's result exactly as /statistics
    returns it, which leaves the response settings as the only place a result
    can be rejected or altered. A handler that altered results would not fail
    this test.
    """
    # A band with every pixel masked, i.e., with no valid pixels.
    empty = ImageData(numpy.ma.array(numpy.zeros((1, 4, 4)), mask=True))

    # What /statistics sends for that band, as the handler receives it. The
    # summary statistics are nan, which BandStatistics accepts and writes as
    # null, so they arrive in sub_response as None.
    sub_response = _post_response(
        "/statistics",
        {**mn_geojson, "properties": {"statistics": empty.statistics()}},
    )["properties"]["statistics"]

    # The handler's result for a series with that single interval. If the
    # response_model reused BandStatistics, this call would raise, because
    # BandStatistics rejects the None its own null became.
    interval = "2024-01-01T00:00:00+00:00/2024-01-31T23:59:59+00:00"
    output = _post_response(
        "/timeseries/statistics",
        {**mn_geojson, "properties": {"statistics": {interval: sub_response}}},
    )

    assert output["properties"]["statistics"][interval] == sub_response


def test_combine_statistics_leaves_out_steps_without_granules():
    """/timeseries/statistics leaves out each step that has no granules.

    A step without granules is excluded, whether /statistics returns a 204 or
    a 200 with empty statistics. A step whose granules have no valid data still
    has an entry for each band, and is retained. See developmentseed/titiler#1579
    """
    b1 = {"min": 0.1, "max": 0.9, "mean": 0.5, "count": 4.0}
    b1_no_valid_pixels = {"min": None, "max": None, "mean": None, "count": 0.0}
    responses = [
        Response(200, json={"properties": {"statistics": {"b1": b1}}}),
        Response(204),
        Response(200, json={"properties": {"statistics": {}}}),
        Response(200, json={"properties": {"statistics": {"b1": b1_no_valid_pixels}}}),
    ]
    datetime_strs = [
        "2024-07-13T00:00:00+00:00/2024-07-13T23:59:59+00:00",
        "2024-07-14T00:00:00+00:00/2024-07-14T23:59:59+00:00",
        "2024-07-15T00:00:00+00:00/2024-07-15T23:59:59+00:00",
        "2024-07-16T00:00:00+00:00/2024-07-16T23:59:59+00:00",
    ]

    assert _combine_statistics(responses, datetime_strs) == {
        "2024-07-13T00:00:00+00:00/2024-07-13T23:59:59+00:00": {"b1": b1},
        "2024-07-16T00:00:00+00:00/2024-07-16T23:59:59+00:00": {
            "b1": b1_no_valid_pixels
        },
    }


@pytest.mark.asyncio
async def test_timestep_request_reports_sub_request_detail_as_is():
    """A failed sub-request's detail reaches the client as is, not as JSON text."""
    client = AsyncClient(
        transport=MockTransport(
            lambda request: Response(
                502,
                json={
                    "detail": "CMR granule search failed with 503 (Service Unavailable)"
                },
            )
        )
    )

    with pytest.raises(HTTPException) as exc_info:
        await _timestep_request(client, "http://testserver/statistics", method="GET")

    assert exc_info.value.status_code == 502
    assert exc_info.value.detail == (
        "CMR granule search failed with 503 (Service Unavailable)"
    )


@pytest.mark.asyncio
async def test_timestep_request_reports_non_json_body_as_is():
    """A failed sub-request whose body is not JSON keeps that body as the detail."""
    client = AsyncClient(
        transport=MockTransport(
            lambda request: Response(504, text="<html>Gateway Timeout</html>")
        )
    )

    with pytest.raises(HTTPException) as exc_info:
        await _timestep_request(client, "http://testserver/statistics", method="GET")

    assert exc_info.value.status_code == 504
    assert exc_info.value.detail == "<html>Gateway Timeout</html>"


@pytest.mark.asyncio
async def test_timestep_request_reports_gateway_message_as_is():
    """A sub-request that API Gateway fails reports the gateway's message as is."""
    client = AsyncClient(
        transport=MockTransport(
            lambda request: Response(503, json={"message": "Service Unavailable"})
        )
    )

    with pytest.raises(HTTPException) as exc_info:
        await _timestep_request(client, "http://testserver/statistics", method="GET")

    assert exc_info.value.status_code == 503
    assert exc_info.value.detail == "Service Unavailable"


@pytest.mark.asyncio
async def test_timestep_client_has_no_timeout():
    """A slow step does not fail at httpx2's 5-second default timeout."""
    async for client in timestep_client():
        assert client.timeout == Timeout(None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method", "url", "body"),
    # Any AOI works, because each request ends at the size check's CMR lookup.
    [
        (
            "POST",
            "/rasterio/timeseries/statistics",
            {
                "type": "Feature",
                "properties": {},
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]],
                },
            },
        ),
        ("GET", "/rasterio/timeseries/bbox/0,0,1,1.gif", None),
    ],
    ids=["statistics", "gif"],
)
async def test_timeseries_answers_other_requests_during_cmr_lookup(
    method, url, body, rasterio_query_params
) -> None:
    """The app answers other requests while a time series request waits on CMR.

    Before sending its steps, /timeseries/statistics and /timeseries/bbox check
    whether the request is too large (`_check_timeseries_size`), which looks up the
    collection in CMR with a sync client. If that lookup ran on the event loop,
    every other request to the process would wait until CMR answered.
    """
    lookup_started = threading.Event()
    other_request_answered = threading.Event()
    answered_during_lookup: list[bool] = []

    def cmr(request):
        # Simulate a slow CMR answering the size check's collection lookup. Hold
        # the answer until the app has answered another request, or for at most 5 s.
        lookup_started.set()
        answered_during_lookup.append(other_request_answered.wait(timeout=5))
        # Answer that no collection matches, so the request ends here.
        return Response(200, json={"hits": 0, "items": []})

    app = FastAPI()
    app.include_router(rasterio_factory.router, prefix="/rasterio")
    app.state.client = Client(
        base_url=CMR_GRANULE_SEARCH_API, transport=MockTransport(cmr)
    )

    @app.get("/ping")
    async def ping():
        return "pong"

    async def ping_once_lookup_starts(client):
        # Send the ping only once the lookup is under way. Waiting in a thread
        # keeps this wait off the event loop, and the 5s cap keeps the test from
        # hanging if the lookup never starts.
        await asyncio.to_thread(lookup_started.wait, 5)
        await client.get("/ping")
        other_request_answered.set()

    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response, _ = await asyncio.gather(
            client.request(
                method,
                url,
                params={**rasterio_query_params, "step": "P1D"},
                json=body,
            ),
            ping_once_lookup_starts(client),
        )

    assert response.status_code == 404, response.text
    assert answered_during_lookup == [True]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method", "url", "body"),
    [
        (
            "POST",
            "/xarray/timeseries/statistics",
            {
                "type": "Feature",
                "properties": {},
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]],
                },
            },
        ),
        ("GET", "/xarray/timeseries/bbox/0,0,1,1.gif", None),
    ],
    ids=["statistics", "gif"],
)
async def test_xarray_timeseries_accepts_a_temporal_list_with_sel(
    method, url, body
) -> None:
    """A `temporal` list works with `sel` on the xarray timeseries routes (#399).

    Each step's request fills `{datetime}` with its own instant, so the route
    itself must not parse the whole list as one datetime.
    """

    def cmr(request):
        # No collection matches, so the request ends after the parameters parse.
        return Response(200, json={"hits": 0, "items": []})

    from titiler.cmr.main import xarray as xarray_factory

    app = FastAPI()
    app.include_router(xarray_factory.router, prefix="/xarray")
    app.state.client = Client(
        base_url=CMR_GRANULE_SEARCH_API, transport=MockTransport(cmr)
    )

    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.request(
            method,
            url,
            params={
                "collection_concept_id": "C0000000000-TEST",
                "variables": "o3",
                "sel": ["time=nearest::{datetime}", "lev=1000"],
                "temporal": "2021-10-10T00:00:00Z,2021-12-10T00:00:00Z",
            },
            json=body,
        )

    assert "Invalid datetime" not in response.text
    assert response.status_code == 404, response.text
