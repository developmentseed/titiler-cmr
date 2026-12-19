"""Timeseries extension for titiler.cmr

The /timeseries endpoints provide an API for retrieving data for a timeseries that
would otherwise need to be sent as a set of independent requests.

The /timeseries endpoints follow this basic pattern to assemble results for a timeseries:
- The 'temporal' parameter (required) is combined with the optional 'step'
  and 'temporal_mode' parameters to produce a list of specific temporal parameters
  that can be passed to the lower-level endpoints.
- The /timeseries endoint will construct a list of GET or POST requests to the
  lower-level endpoint and execute them asynchronously over HTTP
- The results are results are combined into a format appropriate for the endpoint's
  response type (e.g. PNGs combined into a GIF for the /timeseries/bbox endpoint).
"""

import asyncio
import io
import logging
import os
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass, fields
from datetime import datetime, timedelta, timezone
from enum import Enum
from time import time
from types import DynamicClassAttribute
from typing import Annotated, Any, Dict, List, Literal, Optional, Tuple, Union
from urllib.parse import urlencode

import psutil
from attrs import define
from fastapi import APIRouter, Body, Depends, Path, Query, Request, Response
from fastapi.exceptions import HTTPException
from geojson_pydantic import Feature
from geojson_pydantic.geometries import Geometry
from httpx2 import AsyncClient, Client
from httpx2 import Response as HttpxResponse
from isodate import parse_duration
from PIL import Image
from pydantic import BaseModel, FiniteFloat
from rasterio.crs import CRS
from rio_tiler.utils import output_size
from starlette.concurrency import run_in_threadpool
from titiler.core.algorithm import algorithms as available_algorithms
from titiler.core.dependencies import (
    CoordCRSParams,
    DefaultDependency,
    DstCRSParams,
    PartFeatureParams,
)
from titiler.core.factory import BaseFactory, FactoryExtension
from titiler.core.models.mapbox import TileJSON
from titiler.core.resources.enums import ImageType
from titiler.core.resources.responses import GeoJSONResponse

from titiler.cmr.dependencies import (
    CMRXarrayExprParams,
    GranuleSearch,
    GranuleSearchParams,
    interpolated_xarray_ds_params,
)
from titiler.cmr.errors import InvalidDatetime
from titiler.cmr.factory import CMRTilerFactory
from titiler.cmr.logger import logger
from titiler.cmr.query import _cmr_numbers, get_granules
from titiler.cmr.reader import XarrayGranuleReader
from titiler.cmr.settings import ApiSettings
from titiler.cmr.utils import (
    get_aoi_native_shape,
    get_geojson_bounds,
    parse_date,
    parse_datetime,
)

settings = ApiSettings()


def _timeseries_reader_dependency(factory: CMRTilerFactory) -> Callable[..., Any]:
    """The reader dependency the timeseries routes declare.

    The routes forward the request's parameters to each step and never read
    the reader parameters themselves. Each step's request fills a `sel`
    `{datetime}` template with its own instant, so the routes declare the
    parameters `interpolated_xarray_ds_params` wraps instead: it parses the
    whole `temporal`, which fails for a list of instants (#399).
    """
    if factory.reader_dependency is interpolated_xarray_ds_params:
        return CMRXarrayExprParams
    return factory.reader_dependency


# this section should eventually get moved to titiler.extensions.timeseries
timeseries_img_endpoint_params: Dict[str, Any] = {
    "responses": {
        200: {
            "content": {
                "image/gif": {},
            },
            "description": "Return an image.",
        }
    },
    "response_class": Response,
}


# TODO: remove after upgrading to titiler>=0.19
class TimeseriesMediaType(str, Enum):
    """Responses Media types formerly known as MIME types."""

    gif = "image/gif"


class TimeseriesImageType(str, Enum):
    """Available output image type."""

    gif = "gif"

    @DynamicClassAttribute
    def mediatype(self):
        """Return image media type."""
        return TimeseriesMediaType[self._name_].value


# {interval: {band: stats}}. Each stats dict is a /statistics result passed
# through unvalidated, because /statistics already validated it and
# BandStatistics would reject the null it sends for the numeric fields of an
# interval with no valid pixels.
TimeseriesStatistics = Dict[str, Dict[str, Dict[str, Any]]]


class TimeseriesStatisticsInGeoJSON(BaseModel):
    """Statistics model in geojson response."""

    statistics: TimeseriesStatistics

    model_config = {"extra": "allow"}


TimeseriesStatisticsGeoJSON = Feature[Geometry, TimeseriesStatisticsInGeoJSON]

TimeseriesTileJSON = Dict[str, TileJSON]


class TemporalMode(str, Enum):
    """Temporal modes for queries.

    point: queries will be sent for single points in time
    interval: queries will cover the time between two points
    """

    point = "point"
    interval = "interval"


@dataclass
class TimeseriesParams(DefaultDependency):
    """Timeseries parameters"""

    temporal: Annotated[
        Optional[str],
        Query(
            description="Either a date-time, an interval, or a comma-separated list of date-times or intervals."
            "Date and time expressions adhere to rfc3339 ('2020-06-01T09:00:00Z') format."
            "Half-bounded intervals are allowed as long as you provide a start date.",
            openapi_examples={
                "A date-time": {"value": "2018-02-12T09:00:00Z"},
                "A bounded interval": {
                    "value": "2018-02-12T09:00:00Z/2018-03-18T09:00:00Z"
                },
                "Half-bounded intervals (start)": {"value": "2018-02-12T09:00:00Z/.."},
                "A list of date-times": {
                    "value": "2018-02-12T09:00:00Z,2019-01-12T09:00:00Z"
                },
                "A list of intervals": {
                    "value": "2018-02-12T09:00:00Z/2018-03-18T09:00:00Z,2018-04-12T09:00:00Z/2018-05-09T00:00:00Z"
                },
            },
        ),
    ] = None
    datetime_param: Annotated[
        Optional[str],
        Query(alias="datetime", include_in_schema=False),
    ] = None
    step: Annotated[
        Optional[str],
        Query(
            description="Time step between timeseries intervals, expressed as [ISO 8601 duration](https://en.wikipedia.org/wiki/ISO_8601#Durations)"
        ),
    ] = None
    temporal_mode: Annotated[
        Literal[TemporalMode.point, TemporalMode.interval],
        Query(
            description="Point: CMR queries will be made for specific moments in time. "
            "Interval: CMR queries will be made for the intervals between the points along the timeseries and results will be mosaiced into a single array before summarization."
        ),
    ] = TemporalMode.interval

    def __post_init__(self):
        """Apply legacy parameter aliases."""
        if self.datetime_param and not self.temporal:
            self.temporal = self.datetime_param
        if not self.temporal:
            raise HTTPException(400, "'temporal' is required")


# Include the `datetime` HTTP alias so old-style ?datetime=... is also stripped
# from sub-request URLs when building timeseries requests.
timeseries_field_names = {field.name for field in fields(TimeseriesParams)} | {
    "datetime"
}

granule_search_field_names = set(GranuleSearch.model_fields.keys())


def generate_datetime_ranges(
    start_datetime: datetime,
    end_datetime: datetime,
    step: str,
    temporal_mode: Literal[
        TemporalMode.interval, TemporalMode.point
    ] = TemporalMode.interval,
) -> List[Union[Tuple[datetime], Tuple[datetime, datetime]]]:
    """Split a datetime range into step-sized sub-ranges.

    In ``point`` mode each element is a 1-tuple ``(datetime,)`` for the start
    of each step.  In ``interval`` mode each element is a 2-tuple
    ``(start, end)`` where the end is nudged back by 1 second (or 1
    millisecond for sub-second steps) to avoid overlap with the next interval.

    If the computed list would be empty (e.g. ``start_datetime == end_datetime``),
    returns ``[(start_datetime, end_datetime)]``.

    Args:
        start_datetime: Beginning of the overall date range.
        end_datetime: End of the overall date range.
        step: ISO 8601 duration string (e.g. ``"P1D"``, ``"PT1H"``).
        temporal_mode: Whether to produce point instants or closed intervals.

    Returns:
        List of 1-tuples (point mode) or 2-tuples (interval mode).
    """
    step_delta = parse_duration(step)

    ranges: List[Union[Tuple[datetime], Tuple[datetime, datetime]]] = []
    current = start_datetime

    step_timedelta = (current + step_delta) - current
    is_small_timestep = step_timedelta <= timedelta(seconds=1)

    while current < end_datetime:
        if temporal_mode == TemporalMode.point:
            # For points in time case, return a tuple with just one exact datetime
            next_step = current + step_delta
            ranges.append((current,))
        else:
            next_step = min(current + step_delta, end_datetime)
            if next_step == end_datetime:
                ranges.append((current, next_step))
                break

            if is_small_timestep:
                # Subtract 1 millisecond for small timesteps
                ranges.append((current, next_step - timedelta(microseconds=1)))
            else:
                # Subtract 1 second for larger timesteps
                ranges.append((current, next_step - timedelta(seconds=1)))

        current = next_step

        if current == end_datetime:
            ranges.append((end_datetime,))

    if not ranges:
        return [(start_datetime, end_datetime)]

    return ranges


def build_request_urls(
    base_url: str,
    request: Request,
    param_list: List[BaseModel],
):
    """Build lower-level request URLs from a base_url, a request, and a list of
    additional query parameters. Preserves multiple values for the same parameter.
    """
    urls = []

    # Convert query_params to list of tuples, excluding timeseries fields
    excluded_fields = timeseries_field_names | granule_search_field_names
    non_timeseries_params = [
        (key, value)
        for key, value in request.query_params.multi_items()
        if key not in excluded_fields
    ]

    for _params in param_list:
        model_params = []
        for key, value in _params.model_dump(exclude_none=True).items():
            if isinstance(value, list):
                model_params.extend([(str(key), str(v)) for v in value])
            else:
                model_params.append((str(key), str(value)))

        url = (
            f"{base_url}?{urlencode(non_timeseries_params + model_params, doseq=True)}"
        )
        urls.append(url)

    return urls


async def timestep_client() -> AsyncIterator[AsyncClient]:
    """Supply the HTTP client that sends a timeseries request's per-step requests.

    The client has no timeout, so one slow step does not fail the whole request
    at httpx2's 5-second default.
    """
    async with AsyncClient(timeout=None) as client:
        yield client


async def _timestep_request(
    client: AsyncClient,
    url: str,
    method: Literal["POST", "GET"],
    **kwargs,
) -> HttpxResponse:
    """Send a GET or POST request using the provided *client*.

    Args:
        client: An active ``httpx.AsyncClient`` instance.
        url: Full URL to request.
        method: HTTP method — either ``"GET"`` or ``"POST"``.
        **kwargs: Additional arguments forwarded to the underlying httpx method
            (e.g. ``json``).

    Returns:
        The httpx Response object.

    Raises:
        ValueError: If ``method`` is not ``"GET"`` or ``"POST"``.
        HTTPException: The sub-request failed. The status is kept, and the
            detail is the sub-request's own detail, or API Gateway's message
            when the gateway failed the sub-request, or otherwise the body as
            is.
    """
    _method: Any
    if method == "POST":
        _method = client.post
    elif method == "GET":
        _method = client.get
    else:
        raise ValueError(f"{method} must be one of GET or POST")

    response = await _method(url, **kwargs)

    if response.is_success:
        return response

    try:
        body = response.json()
        detail = body["detail"] if "detail" in body else body["message"]
    except (ValueError, KeyError, TypeError):
        detail = response.text

    raise HTTPException(status_code=response.status_code, detail=detail)


async def _fetch_statistics(
    client: AsyncClient,
    url: str,
    geojson: Feature,
) -> HttpxResponse:
    """Fetch a statistics sub-request and return the parsed response dict."""
    return await _timestep_request(
        client,
        url,
        method="POST",
        json=geojson.model_dump(exclude_none=True),
    )


async def _fetch_tilejson(client: AsyncClient, url: str) -> dict[str, Any]:
    """Fetch a TileJSON sub-request and return the parsed JSON body."""
    response = await _timestep_request(client, url, method="GET")
    return await run_in_threadpool(response.json)


async def _fetch_png(client: AsyncClient, url: str) -> Optional[Image.Image]:
    """Fetch a PNG sub-request and return an opened PIL Image, or ``None`` for 204."""
    response = await _timestep_request(client, url, method="GET")
    if response.status_code == 200:
        return await run_in_threadpool(Image.open, io.BytesIO(response.content))
    if response.status_code == 204:
        return None
    raise HTTPException(status_code=response.status_code, detail=response.text)


def _combine_statistics(
    responses: Sequence[HttpxResponse],
    datetime_strs: Sequence[str],
) -> dict[str, Any]:
    """Map each datetime to the statistics parsed from its step's response.

    A step without granules is left out, whether /statistics answered it with 204
    or with 200 and empty statistics.
    """
    return {
        datetime_str: stats
        for response, datetime_str in zip(responses, datetime_strs)
        if response.status_code == 200
        and (stats := response.json()["properties"]["statistics"])
    }


def _encode_gif(frames: Sequence[Image.Image], fps: int) -> bytes:
    """Encode *frames* as a looping animated GIF played at *fps*.

    Decoding the lazily opened frames and encoding the GIF are both CPU bound.
    """
    gif_bytes = io.BytesIO()
    frames[0].save(
        gif_bytes,
        format="GIF",
        save_all=True,
        append_images=frames[1:],
        loop=0,
        duration=1000 // fps,
    )
    return gif_bytes.getvalue()


# The rest is titiler-cmr specific

TimeseriesCMRQueryParameters = List[GranuleSearch]


def timeseries_cmr_query(  # noqa: C901
    request: Request,
    granule_search: GranuleSearch = Depends(GranuleSearchParams),
    timeseries_params: TimeseriesParams = Depends(TimeseriesParams),
    minx: Optional[FiniteFloat] = None,
    miny: Optional[FiniteFloat] = None,
    maxx: Optional[FiniteFloat] = None,
    maxy: Optional[FiniteFloat] = None,
) -> TimeseriesCMRQueryParameters:
    """Convert a timeseries query into a set of CMR query parameters.

    If no step is provided with timeseries_params, a query will be sent to CMR
    to identify all unique timesteps in granules between the provided start/stop_datetime.
    """
    if not granule_search.collection_concept_id:
        raise HTTPException(status_code=400, detail="collection_concept_id is required")

    if timeseries_params.temporal is None:
        raise HTTPException(status_code=400, detail="temporal is required")
    temporal_inputs = timeseries_params.temporal.split(",")

    temporal_params = []

    for temporal_input in temporal_inputs:
        try:
            datetime_, start, end = parse_datetime(temporal_input)
        except InvalidDatetime as e:
            raise HTTPException(
                status_code=400,
                detail=f"{timeseries_params.temporal} is an invalid temporal input",
            ) from e

        if datetime_:
            temporal_params.append(datetime_.isoformat())

        elif start and timeseries_params.step:
            datetime_ranges = generate_datetime_ranges(
                start_datetime=start,
                end_datetime=end or datetime.now(tz=timezone.utc),
                step=timeseries_params.step,
                temporal_mode=timeseries_params.temporal_mode,
            )

            temporal_params.extend(
                [
                    "/".join([t.isoformat() for t in datetime_range])
                    for datetime_range in datetime_ranges
                ]
            )

        # if a start (and possibly end) are provided but no step, query CMR to identify
        # unique timestamps from available granules
        elif start and not timeseries_params.step:
            search_end = end or datetime.now(tz=timezone.utc)
            bbox_str = (
                _cmr_numbers(minx, miny, maxx, maxy)
                if (
                    minx is not None
                    and miny is not None
                    and maxx is not None
                    and maxy is not None
                )
                else granule_search.bounding_box
            )
            cmr_search = GranuleSearch(
                # Keep the request's filters, so every timestep comes from a
                # granule that matches them. Leave out sort_key, which only
                # chooses among granules within a step. Here it would reorder
                # the timesteps and change which granules fit get_granules' limit.
                # Exclude temporal and bounding_box so they can be passed as
                # keywords (Python rejects a keyword given twice).
                **granule_search.model_dump(
                    exclude={"temporal", "bounding_box", "sort_key"}
                ),
                temporal=f"{start.isoformat()}/{search_end.isoformat()}",
                bounding_box=bbox_str,
            )

            midpoints = []

            for granule in get_granules(cmr_search, client=request.app.state.client):
                extent = granule.temporal_extent
                rdt = extent.range_date_time if extent else None

                if rdt and rdt.beginning_date_time:
                    g_start = parse_date(rdt.beginning_date_time)
                    g_end = (
                        parse_date(rdt.ending_date_time)
                        if rdt.ending_date_time
                        else g_start
                    )
                    midpoints.append(g_start + (g_end - g_start) / 2)
                elif extent and extent.single_date_time:
                    # A granule without a RangeDateTime specifies its time as a
                    # SingleDateTime (e.g., ASTER AST14DEM).
                    single = parse_date(extent.single_date_time)
                    midpoints.append(single)

            # CMR returns every granule that overlaps the range, so a granule
            # can start inside it and have its midpoint after the end (or end
            # inside it, with its midpoint before the start). A step is named
            # and searched by its midpoint, so leave out a step whose midpoint
            # is outside the range. If no midpoint is inside the range (e.g.,
            # January 1-10 for a monthly collection), keep every step, because
            # the granules that overlap the range are its only data.
            inside = [m for m in midpoints if start <= m <= search_end]
            temporal_params.extend(m.isoformat() for m in inside or midpoints)

        else:
            raise HTTPException(
                status_code=400,
                detail="you must provide a temporal interval with a defined start time or a "
                "list of comma-separated temporal strings",
            )

    if len(temporal_params) > settings.time_series_max_requests:
        raise HTTPException(
            status_code=400,
            detail=f"this request ({len(temporal_params)}) exceeds the maximum number of distinct "
            f"time series points/intervals of {settings.time_series_max_requests}",
        )

    # Use the constructor, not model_copy, so normalize_temporal turns a
    # single-datetime step into a closed interval (CMR reads a bare datetime as
    # open-ended). Exclude temporal so it can be passed as a keyword (Python
    # rejects a keyword given twice).
    return [
        GranuleSearch(
            **granule_search.model_dump(exclude={"temporal"}), temporal=temporal_
        )
        for temporal_ in temporal_params
    ]


def timeseries_cmr_query_no_bbox(
    request: Request,
    granule_search: GranuleSearch = Depends(GranuleSearchParams),
    timeseries_params: TimeseriesParams = Depends(TimeseriesParams),
) -> TimeseriesCMRQueryParameters:
    """Timeseries query but without bbox as a parameter.

    Needed this because FastAPI would expect bbox in the POST request body for
    the /timeseries/statistics endpoint when using Depends(timeseries_query)
    """
    return timeseries_cmr_query(
        request=request,
        granule_search=granule_search,
        timeseries_params=timeseries_params,
        minx=None,
        miny=None,
        maxx=None,
        maxy=None,
    )


def _check_timeseries_size(
    *,
    steps: Sequence[GranuleSearch],
    image_params: PartFeatureParams,
    is_xarray: bool,
    bounds: tuple[float, float, float, float],
    coord_crs: CRS | None,
    client: Client,
    endpoint: str,
    max_total_size: float,
) -> None:
    """Reject a timeseries request that is too large.

    Each step's AOI is sized at the collection's native resolution, which
    takes a CMR collection lookup, and its output size follows from width,
    height, and max_size the way rio-tiler derives it. A rasterio step reads
    at its output size. An xarray step reads its AOI at native resolution
    before reprojecting it to the output size, so it is sized by the larger of
    the two.

    The AOI is sized in degrees, but each step reads in dst_crs, or in
    coord_crs when dst_crs is unset. A projected read CRS far from the
    equator can change the output that a lone width or height, or max_size,
    implies.

    A collection whose CMR record does not include a resolution is not
    checked.

    Raises:
        HTTPException: 400 if one step, or all steps together, are over the
            size limits in the settings. Errors from the CMR collection
            lookup, such as a 404 for an unknown collection, pass through.
    """
    if not steps:
        # A request without steps does not read any images, so it is never too large.
        return

    concept_id = steps[0].collection_concept_id
    # timeseries_cmr_query rejects a request without a collection_concept_id.
    assert concept_id is not None

    native = get_aoi_native_shape(concept_id, client, *bounds, coord_crs=coord_crs)

    if native is None:
        return

    native_height, native_width = native
    output_height, output_width = output_size(
        dataset_height=native_height,
        dataset_width=native_width,
        output_height=image_params.height,
        output_width=image_params.width,
        max_size=image_params.max_size,
    )
    native_pixels = native_height * native_width
    output_pixels = output_height * output_width
    pixels_per_step = output_pixels
    tip = ""

    if is_xarray:
        pixels_per_step = max(native_pixels, output_pixels)
        remedy = (
            "a smaller width and height"
            if output_pixels > native_pixels
            else "a smaller AOI"
        )
    elif image_params.height or image_params.width:
        remedy = "a smaller width and height"
    elif image_params.max_size:
        remedy = "a smaller AOI or max_size"
    else:
        remedy = "a smaller AOI"
        tip = ", or set width and height or max_size"

    if pixels_per_step > settings.time_series_max_image_size:
        raise HTTPException(
            status_code=400,
            detail=f"Each time step of this request is too large for the {endpoint} "
            f"endpoint for this dataset. Try again with {remedy}{tip}.",
        )

    if pixels_per_step * len(steps) > max_total_size:
        raise HTTPException(
            status_code=400,
            detail=f"This request is too large for the {endpoint} endpoint for "
            f"this dataset. Try again with {remedy} or fewer time steps than "
            f"{len(steps)}{tip}.",
        )


timeseries_router = APIRouter()


@timeseries_router.get(
    "/timeseries",
    response_model=TimeseriesCMRQueryParameters,
    response_model_exclude_none=True,
    responses={
        200: {
            "description": "Return the list of concept_id and datetime query parameters "
            "for a timeseries query"
        }
    },
    tags=["Timeseries"],
)
def get_timeseries_parameters(
    query=Depends(timeseries_cmr_query),
):
    """Get timeseries request parameters"""
    return query


@define
class TimeseriesExtension(FactoryExtension):
    """Timeseries extension"""

    def register(self, factory: BaseFactory) -> None:
        """Register timeseries endpoints to the MosaicTilerFactory"""
        assert isinstance(factory, CMRTilerFactory)
        self.register_statistics(factory=factory)
        self.register_tilejson(factory=factory)
        self.register_images(factory=factory)

    def register_statistics(self, factory: CMRTilerFactory):
        """Register timeseries statistics endpoint"""
        is_xarray = factory.dataset_reader == XarrayGranuleReader

        @factory.router.post(
            "/timeseries/statistics",
            summary="Summary statistics for each point/interval along a timeseries",
            response_model=TimeseriesStatisticsGeoJSON,
            response_model_exclude_none=True,
            response_class=GeoJSONResponse,
            responses={
                200: {
                    "content": {"application/geo+json": {}},
                    "description": "Return timeseries statistics for geojson features.",
                }
            },
            tags=["Timeseries", "Statistics"],
        )
        async def timeseries_geojson_statistics(
            request: Request,
            geojson: Annotated[
                Feature,
                Body(description="GeoJSON Feature.", embed=False),
            ],
            query=Depends(timeseries_cmr_query_no_bbox),
            coord_crs=Depends(CoordCRSParams),
            dst_crs=Depends(DstCRSParams),
            reader_params=Depends(_timeseries_reader_dependency(factory)),
            dataset_params=Depends(factory.dataset_dependency),
            layer_params=Depends(factory.layer_dependency),
            post_process=Depends(factory.process_dependency),
            stats_params=Depends(factory.stats_dependency),
            histogram_params=Depends(factory.histogram_dependency),
            image_params=Depends(factory.img_part_dependency),
            client: AsyncClient = Depends(timestep_client),
        ):
            """For all points/intervals along a timeseries, calculate summary statistics
            for the pixels that intersect a GeoJSON feature.
            """
            start_time = time()
            process = psutil.Process(os.getpid())
            logging.info("Checking size of time series request")
            await run_in_threadpool(
                _check_timeseries_size,
                steps=query,
                image_params=image_params,
                is_xarray=is_xarray,
                bounds=get_geojson_bounds(geojson),
                coord_crs=coord_crs,
                client=request.app.state.client,
                endpoint="/timeseries/statistics",
                max_total_size=settings.time_series_statistics_max_total_size,
            )

            logging.info(
                f"Initial memory usage: {process.memory_info().rss / 1024 / 1024} MB"
            )
            urls = build_request_urls(
                base_url=str(factory.url_for(request, "geojson_statistics")),
                request=request,
                param_list=query,
            )

            timestep_requests = await asyncio.gather(
                *[_fetch_statistics(client, url, geojson) for url in urls]
            )

            logging.info(
                f"Time to fetch individual statistics: {time() - start_time:.2f}s"
            )
            logging.info(
                f"Memory after fetching: {process.memory_info().rss / 1024 / 1024} MB"
            )
            logging.info(f"Number of statistics responses: {len(timestep_requests)}")
            logging.info(
                f"Starting stats reduction with {len(timestep_requests)} items"
            )
            combine_start = time()
            datetime_strs = [d.temporal for d in query]
            if geojson.properties is None:
                geojson.properties = {}
            geojson.properties["statistics"] = await run_in_threadpool(
                _combine_statistics, timestep_requests, datetime_strs
            )

            logging.info(f"Time to create output: {time() - combine_start:.2f}s")
            logging.info(f"Total time: {time() - start_time:.2f}s")
            logging.info(
                f"Final memory usage: {process.memory_info().rss / 1024 / 1024} MB"
            )
            return geojson

    def register_tilejson(self, factory: CMRTilerFactory):
        """Register tilejson timeseries endpoint"""

        @factory.router.get(
            "/timeseries/{tileMatrixSetId}/tilejson.json",
            summary="TileJSON for all points/intervals along a timeseries",
            response_model=TimeseriesTileJSON,
            responses={
                200: {"description": "Return a set of tilejsons for a timeseries"}
            },
            response_model_exclude_none=True,
            tags=["Timeseries", "TileJSON"],
        )
        async def timeseries_tilejson(
            request: Request,
            tileMatrixSetId: Annotated[
                Literal[tuple(factory.supported_tms.list())],  # type: ignore[valid-type]
                Path(description="Identifier for a supported TileMatrixSet"),
            ],
            query=Depends(timeseries_cmr_query),
            tile_format: Annotated[
                Optional[ImageType],
                Query(
                    description="Default will be automatically defined if the output image needs a mask (png) or not (jpeg).",
                ),
            ] = None,
            tile_scale: Annotated[
                int,
                Query(
                    gt=0, lt=4, description="Tile size scale. 1=256x256, 2=512x512..."
                ),
            ] = 1,
            minzoom: Annotated[
                Optional[int],
                Query(description="Overwrite default minzoom."),
            ] = None,
            maxzoom: Annotated[
                Optional[int],
                Query(description="Overwrite default maxzoom."),
            ] = None,
            reader_params=Depends(_timeseries_reader_dependency(factory)),
            dataset_params=Depends(factory.dataset_dependency),
            layer_params=Depends(factory.layer_dependency),
            post_process=Depends(available_algorithms.dependency),
            colormap=Depends(factory.colormap_dependency),
            render_params=Depends(factory.render_dependency),
            client: AsyncClient = Depends(timestep_client),
        ) -> TimeseriesTileJSON:
            """Get a set of tilejsons for all points/intervals along a timeseries."""
            urls = build_request_urls(
                base_url=str(
                    factory.url_for(
                        request, "tilejson", tileMatrixSetId=tileMatrixSetId
                    )
                ),
                request=request,
                param_list=query,
            )

            results = await asyncio.gather(
                *[_fetch_tilejson(client, url) for url in urls]
            )

            datetime_strs = [d.temporal for d in query]

            return dict(zip(datetime_strs, results))

    def register_images(self, factory: CMRTilerFactory):
        """Register image preview methods"""
        is_xarray = factory.dataset_reader == XarrayGranuleReader

        prefix = factory.router_prefix.strip("/")

        @factory.router.get(
            "/timeseries/bbox/{minx},{miny},{maxx},{maxy}.{format}",
            tags=["Timeseries", "Images"],
            operation_id=f"{prefix}_timeseries_gif_default_size"
            if prefix
            else "timeseries_gif_default_size",
            summary="Create an animation from a timeseries of PNGs (default size)",
            **timeseries_img_endpoint_params,
        )
        @factory.router.get(
            "/timeseries/bbox/{minx},{miny},{maxx},{maxy}/{width}x{height}.{format}",
            tags=["Timeseries", "Images"],
            operation_id=f"{prefix}_timeseries_gif_custom_size"
            if prefix
            else "timeseries_gif_custom_size",
            summary="Create an animation from a timeseries of PNGs (custom size)",
            **timeseries_img_endpoint_params,
        )
        async def bbox_timeseries_image(
            request: Request,
            minx: Annotated[float, Path(description="Bounding box min X")],
            miny: Annotated[float, Path(description="Bounding box min Y")],
            maxx: Annotated[float, Path(description="Bounding box max X")],
            maxy: Annotated[float, Path(description="Bounding box max Y")],
            format: Annotated[
                Optional[TimeseriesImageType],
                "Default will be automatically defined if the output image needs a mask (png) or not (jpeg).",
            ] = TimeseriesImageType.gif,
            query=Depends(timeseries_cmr_query),
            fps: Annotated[
                int,
                Query(gt=1, description="Frames per second for the gif"),
            ] = 10,
            coord_crs=Depends(CoordCRSParams),
            dst_crs=Depends(DstCRSParams),
            reader_params=Depends(_timeseries_reader_dependency(factory)),
            dataset_params=Depends(factory.dataset_dependency),
            layer_params=Depends(factory.layer_dependency),
            post_process=Depends(factory.process_dependency),
            image_params=Depends(factory.img_part_dependency),
            colormap=Depends(factory.colormap_dependency),
            render_params=Depends(factory.render_dependency),
            client: AsyncClient = Depends(timestep_client),
        ):
            """Create an animation along a timeseries for a bbox.

            Currently only the `GIF` format is supported but `MP4` is on the roadmap.
            """
            start_time = time()
            process = psutil.Process(os.getpid())

            await run_in_threadpool(
                _check_timeseries_size,
                steps=query,
                image_params=image_params,
                is_xarray=is_xarray,
                bounds=(minx, miny, maxx, maxy),
                coord_crs=coord_crs,
                client=request.app.state.client,
                endpoint="/timeseries/bbox",
                max_total_size=settings.time_series_image_max_total_size,
            )

            logging.info(
                f"Initial memory usage: {process.memory_info().rss / 1024 / 1024} MB"
            )

            path_params = {
                "minx": minx,
                "miny": miny,
                "maxx": maxx,
                "maxy": maxy,
            }

            if image_params.height is not None and image_params.width is not None:
                path_params["height"] = image_params.height
                path_params["width"] = image_params.width

            urls = build_request_urls(
                base_url=str(
                    factory.url_for(
                        request,
                        "bbox_image",
                        format="png",
                        **path_params,
                    )
                ),
                request=request,
                param_list=query,
            )

            logger.info(f"generated {len(urls)} request urls")

            pngs = await asyncio.gather(*[_fetch_png(client, url) for url in urls])

            # Filter out ``None`` values from 204 responses.
            valid_pngs: list[Image.Image] = [img for img in pngs if img is not None]

            if not valid_pngs:
                raise HTTPException(
                    status_code=204,
                    detail="No images available for the requested timeseries",
                )

            logging.info(f"Time to fetch PNGs: {time() - start_time:.2f}s")
            logging.info(
                f"Memory after fetching: {process.memory_info().rss / 1024 / 1024} MB"
            )
            logging.info("Number of PNG responses: %d", len(valid_pngs))
            logging.info("First image dimensions: %s", valid_pngs[0].size)

            logging.info("Starting GIF creation with %d frames", len(valid_pngs))
            gif_start = time()

            gif_bytes = await run_in_threadpool(_encode_gif, valid_pngs, fps)

            logging.info(f"Time to create GIF: {time() - gif_start:.2f}s")
            logging.info(f"Total time: {time() - start_time:.2f}s")
            logging.info(
                f"Final memory usage: {process.memory_info().rss / 1024 / 1024} MB"
            )

            return Response(gif_bytes, media_type=TimeseriesMediaType.gif)
