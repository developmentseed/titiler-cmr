"""CMR granule and collection search functions."""

import time
from decimal import Decimal
from typing import Any, Generator

import shapely
from fastapi import HTTPException
from geojson_pydantic.geometries import Geometry, Point
from httpx2 import (
    Client,
    ConnectTimeout,
    DecodingError,
    NetworkError,
    ReadTimeout,
    RemoteProtocolError,
    Request,
    Response,
    WriteTimeout,
)
from pydantic import BaseModel, ValidationError
from shapely.geometry import shape

from titiler.cmr.errors import CMROutage, CMRQueryTimeout
from titiler.cmr.logger import logger
from titiler.cmr.models import (
    Collection,
    CollectionSearchResponse,
    Granule,
    GranuleSearch,
    GranuleSearchResponse,
)

CMR_GRANULE_SEARCH_API = "https://cmr.earthdata.nasa.gov/search"
# The most granules CMR returns for one search request
CMR_MAX_PAGE_SIZE = 2000

# CMR's search proxy answers 429 with a Retry-After of 5 or 10 seconds when a lane
# is full. A search waits at most this long before its one retry, so the request
# still fits in the Lambda timeout.
CMR_RETRY_AFTER_MAX_SECONDS = 10


def _cmr_numbers(*values: float) -> str:
    """Join values as plain decimals because CMR rejects exponent notation."""
    return ",".join(format(Decimal(str(value)), "f") for value in values)


def _combine_bbox_and_geometry(bounding_box: str, geometry: Geometry) -> str:
    """Intersect a bounding_box string with a geometry.

    bounding_box format: "minx,miny,maxx,maxy"
    Raises NoAssetFoundError if the two do not overlap.
    Returns a new bounding_box string for their intersection.
    """
    from rio_tiler.errors import NoAssetFoundError

    minx, miny, maxx, maxy = [float(v) for v in bounding_box.split(",")]
    bbox_shape = shapely.geometry.box(minx, miny, maxx, maxy)
    geom_shape = shapely.geometry.shape(geometry.model_dump())

    intersection = bbox_shape.intersection(geom_shape)
    if intersection.is_empty:
        raise NoAssetFoundError("Provided bounding_box and geometry do not overlap")

    ix_minx, ix_miny, ix_maxx, ix_maxy = intersection.bounds
    return _cmr_numbers(ix_minx, ix_miny, ix_maxx, ix_maxy)


def _geometry_to_cmr_params(geometry: Geometry) -> dict[str, str]:
    """Convert a GeoJSON geometry to CMR spatial search parameters.

    Points map to CMR's `point` parameter (lon,lat).
    All other geometry types map to CMR's `bounding_box` parameter
    derived from the geometry's own bounds (minx,miny,maxx,maxy).
    """
    if isinstance(geometry, Point):
        lon, lat, *_ = geometry.coordinates
        return {"point": _cmr_numbers(lon, lat)}

    minx, miny, maxx, maxy = shape(geometry.model_dump()).bounds
    return {"bounding_box": _cmr_numbers(minx, miny, maxx, maxy)}


def _send_cmr_search(client: Client, request: Request) -> Response:
    """Send a CMR search request and return its successful response.

    Only failures on CMR's side become CMRQueryTimeout or CMROutage. Any other
    httpx error (a full connection pool, a malformed header, a proxy setting)
    is titiler-cmr's own fault, so it propagates and becomes a 500.

    Raises:
        CMRQueryTimeout: CMR did not answer in time.
        CMROutage: CMR could not be reached, sent a body that could not be
            decoded, or answered with a 3xx or 5xx, so the failure is CMR's,
            not the request's.
        HTTPException: CMR answered with a 4xx. The status is kept, and the
            detail is CMR's error messages as plain text, or the body as is
            when it does not carry CMR's messages. A 429 is retried once after
            its Retry-After (at most CMR_RETRY_AFTER_MAX_SECONDS); a second 429
            is raised with CMR's Retry-After header.
    """
    response = _send_once(client, request)

    if response.status_code == 429:
        # CMR's search proxy refused the request because a lane is full: wait as
        # it asks, within limits, and try once more.
        time.sleep(_retry_after_seconds(response))
        response = _send_once(client, request)
        if response.status_code == 429:
            raise HTTPException(
                429,
                _cmr_error_detail(response),
                headers={"Retry-After": response.headers["Retry-After"]}
                if "Retry-After" in response.headers
                else None,
            )

    if response.is_success:
        return response

    if not response.is_client_error:
        raise CMROutage(
            f"CMR search failed with {response.status_code} ({response.reason_phrase})"
            f" for {request.url}"
        )

    raise HTTPException(response.status_code, _cmr_error_detail(response))


def _retry_after_seconds(response: Response) -> float:
    """Seconds to wait before retrying a 429, from its Retry-After header.

    A missing or non-numeric header (Retry-After may also be an HTTP date) and a
    longer wait both give CMR_RETRY_AFTER_MAX_SECONDS.
    """
    try:
        seconds = float(response.headers.get("Retry-After", ""))
    except ValueError:
        return CMR_RETRY_AFTER_MAX_SECONDS
    return min(max(seconds, 0), CMR_RETRY_AFTER_MAX_SECONDS)


def _cmr_error_detail(response: Response) -> str:
    """CMR's error messages as plain text, or the body as is without them."""
    try:
        errors = response.json()["errors"]
        return (
            "; ".join(errors) if isinstance(errors, list) and errors else response.text
        )
    except (ValueError, KeyError, TypeError):
        return response.text


def _send_once(client: Client, request: Request) -> Response:
    """Send a CMR search request once, mapping CMR-side transport failures."""
    try:
        return client.send(request)
    except (ConnectTimeout, ReadTimeout, WriteTimeout) as e:
        raise CMRQueryTimeout(
            f"CMR search timed out after {client.timeout.read} seconds"
            f" for {request.url}"
        ) from e
    except (NetworkError, RemoteProtocolError, DecodingError) as e:
        raise CMROutage(
            f"CMR search failed: {str(e) or type(e).__name__} for {request.url}"
        ) from e


def _parse_cmr_response[M: BaseModel](response: Response, model: type[M]) -> M:
    """Parse a successful CMR search response into its model.

    Raises:
        CMROutage: the body is not JSON, or not the shape of a search result,
            so CMR answered with something other than a search result.
    """
    try:
        return model.model_validate_json(response.content)
    except ValidationError as e:
        raise CMROutage(
            f"CMR search returned an unreadable response for {response.request.url}"
        ) from e


def _build_granule_params(
    search_params: GranuleSearch,
    geometry: Geometry | None,
    page_size: int,
) -> dict[str, Any]:
    """Build the CMR query params dict from search parameters and optional geometry."""
    dumped = search_params.model_dump(exclude_none=True)
    sort_keys = dumped.pop("sort_key", None)
    attributes = dumped.pop("attribute", None)
    params: dict[str, Any] = {"page_size": page_size, **dumped}
    if sort_keys:
        params["sort_key[]"] = sort_keys
    if attributes:
        params["attribute[]"] = attributes
    if geometry:
        if search_params.bounding_box:
            params["bounding_box"] = _combine_bbox_and_geometry(
                search_params.bounding_box, geometry
            )
        else:
            params.update(_geometry_to_cmr_params(geometry))
    return params


def _is_fully_covered(
    granule: Granule,
    search_shape: shapely.Geometry | None,
    covered: shapely.Geometry,
    coverage_tolerance: float = 0.0,
) -> tuple[bool, shapely.Geometry]:
    """Update covered area with granule geometry and return (done, covered).

    Args:
        granule: The granule whose geometry is unioned into covered.
        search_shape: The search geometry to check coverage against.
        covered: Accumulated union of granule geometries so far.
        coverage_tolerance: Buffer (in degrees) applied to search_shape before the
            covered_by check. Requires granule polygons to extend this far beyond
            the tile edge before declaring full coverage, compensating for CMR
            polygon overshoot relative to actual raster data boundaries.

    Returns:
        Tuple of (fully_covered, updated_covered).
    """
    if search_shape is None or granule.geometry is None:
        return False, covered
    covered = covered.union(shapely.geometry.shape(granule.geometry))
    check = (
        search_shape.buffer(coverage_tolerance) if coverage_tolerance else search_shape
    )
    return check.covered_by(covered), covered


def get_granules(
    search_params: GranuleSearch,
    client: Client,
    geometry: Geometry | None = None,
    page_size: int = 100,
    limit: int = 100,
    exitwhenfull: bool = False,
    coverage_tolerance: float = 0.0,
    skipcovered: bool = False,
) -> Generator[Granule, None, None]:
    """Run a granule search.

    If exitwhenfull is True and a geometry is provided, stops early once the
    union of returned granule geometries fully covers the search geometry.

    If skipcovered is True, granules whose geometry is identical to a previously
    yielded granule geometry are skipped (deduplicates repeat-pass coverage).

    Args:
        search_params: CMR granule search parameters.
        client: HTTP client to use for CMR requests.
        geometry: Optional spatial filter geometry.
        page_size: Number of granules to ask CMR for in the first request, up to
            limit and CMR_MAX_PAGE_SIZE. Each later request asks for twice as many
            as the one before, up to the granules left under limit and
            CMR_MAX_PAGE_SIZE, so a search that reads every granule sends few
            requests, and one that stops once its granules cover the geometry
            leaves unused only part of its last request.
        limit: Maximum total number of granules to return.
        exitwhenfull: Stop early once the search geometry is fully covered.
        coverage_tolerance: Buffer (in degrees) applied when checking full
            coverage. A small positive value (e.g. 1e-4) reduces slivers caused
            by imprecise CMR polygon edges.
        skipcovered: Skip any granule whose geometry equals a geometry already
            yielded in this search.

    Any httpx error on titiler-cmr's side (e.g., a full connection pool)
    propagates as is.

    Raises:
        CMRQueryTimeout: CMR did not answer in time.
        CMROutage: CMR could not be reached, did not answer with a search
            result, or answered with a 3xx or 5xx.
        HTTPException: CMR answered with a 4xx, with its status and messages.
    """
    params = _build_granule_params(
        search_params, geometry, min(page_size, limit, CMR_MAX_PAGE_SIZE)
    )
    search_shape = (
        shapely.geometry.shape(geometry.model_dump())
        if exitwhenfull and geometry
        else None
    )
    covered: shapely.Geometry = shapely.GeometryCollection()
    seen_geometries: list[shapely.Geometry] = []

    headers: dict[str, str] = {}
    n_found = 0
    n_yielded = 0

    while n_yielded < limit:
        request = client.build_request(
            method="GET", url="granules.umm_json", params=params, headers=headers
        )
        logger.info("Querying CMR: %s with headers %s", request.url, headers)
        response = _send_cmr_search(client, request)
        result = _parse_cmr_response(response, GranuleSearchResponse)
        logger.debug("Found %d granules", len(result.items))

        for granule in result.items:
            n_found += 1

            if skipcovered and granule.geometry is not None:
                granule_shape = shapely.geometry.shape(granule.geometry)
                if any(granule_shape.equals(seen) for seen in seen_geometries):
                    logger.debug("Skipping granule with duplicate geometry")
                    continue
                seen_geometries.append(granule_shape)

            n_yielded += 1
            yield granule

            if n_yielded >= limit:
                return

            done, covered = _is_fully_covered(
                granule, search_shape, covered, coverage_tolerance
            )
            if done:
                logger.info("Search geometry fully covered, stopping early")
                return

        if n_found >= result.hits or not (
            cmr_search_after := response.headers.get("cmr-search-after")
        ):
            break

        params["page_size"] = min(
            limit - n_yielded, CMR_MAX_PAGE_SIZE, 2 * params["page_size"]
        )
        headers["cmr-search-after"] = cmr_search_after


def get_collection(concept_id: str, client: Client) -> Collection:
    """Fetch UMM metadata for a CMR collection by concept_id.

    Any httpx error on titiler-cmr's side (e.g., a full connection pool)
    propagates as is.

    Raises:
        CMRQueryTimeout: CMR did not answer in time.
        CMROutage: CMR could not be reached, did not answer with a search
            result, or answered with a 3xx or 5xx.
        HTTPException: 404 if the collection is not found, otherwise CMR's 4xx
            status and messages.
    """
    request = client.build_request(
        method="GET", url="collections.umm_json", params={"concept_id": concept_id}
    )
    response = _send_cmr_search(client, request)
    result = _parse_cmr_response(response, CollectionSearchResponse)

    if not result.items:
        raise HTTPException(404, f"concept_id {concept_id} not found")

    return result.items[0].umm
