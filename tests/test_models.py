"""Tests for CMR Pydantic models."""

from titiler.cmr.models import (
    ArchiveAndDistributionInfo,
    CollectionSearchResponse,
    DataGranule,
    Granule,
    GranuleSearch,
    RelatedUrl,
)


def test_collection_resolution_allows_partial_generic_resolution() -> None:
    """Collection UMM metadata can omit one resolution dimension."""
    response = CollectionSearchResponse.model_validate(
        {
            "items": [
                {
                    "umm": {
                        "TemporalExtents": [],
                        "SpatialExtent": {
                            "HorizontalSpatialDomain": {
                                "ResolutionAndCoordinateSystem": {
                                    "HorizontalDataResolution": {
                                        "GenericResolutions": [
                                            {"YDimension": 250, "Unit": "Not provided"}
                                        ]
                                    }
                                }
                            }
                        },
                    }
                }
            ]
        }
    )

    assert response.items[0].umm.resolution_degrees == (None, None)


def test_granule_search_empty_bounding_box_is_none() -> None:
    """An empty bounding_box is the same as an omitted one."""
    assert GranuleSearch(bounding_box="").bounding_box is None


def _granule_with_names(urls: list[str], names: list[str]) -> Granule:
    """A granule linking *urls* (S3 and HTTPS) and listing *names*."""
    return Granule(
        id="G1",
        granule_ur="G1",
        collection_concept_id="C1",
        related_urls=[
            link
            for url in urls
            for link in (
                RelatedUrl(**{"URL": url, "Type": "GET DATA VIA DIRECT ACCESS"}),
                RelatedUrl(
                    **{
                        "URL": url.replace("s3://bucket/", "https://data.example/"),
                        "Type": "GET DATA",
                    }
                ),
            )
        ],
        data_granule=DataGranule(
            archive_and_distribution_information=[
                ArchiveAndDistributionInfo(name=name) for name in names
            ]
        ),
    )


def test_get_assets_ignores_names_that_match_none_of_the_files() -> None:
    """A stale name list (#387) does not hide the granule's files."""
    granule = _granule_with_names(
        ["s3://bucket/EMIT_L3_ASA_002.nc"],
        ["EMIT_L3_ASA_001.nc", "EMIT_L3_ASA_001.png"],
    )
    assets = granule.get_assets()
    assert [asset.direct_href for asset in assets.values()] == [
        "s3://bucket/EMIT_L3_ASA_002.nc"
    ]


def test_get_assets_keeps_only_the_named_files_when_a_name_matches() -> None:
    """Names that match a linked file still restrict the assets to those files."""
    granule = _granule_with_names(
        ["s3://bucket/data.nc", "s3://bucket/data.nc.dmrpp"],
        ["data.nc"],
    )
    assets = granule.get_assets()
    assert [asset.direct_href for asset in assets.values()] == ["s3://bucket/data.nc"]
