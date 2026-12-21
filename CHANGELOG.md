# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## [1.2.1](https://github.com/developmentseed/titiler-cmr/compare/v1.2.0...v1.2.1) (2026-12-21)


### Bug Fixes

* list the factories' conformance classes in /conformance ([#411](https://github.com/developmentseed/titiler-cmr/issues/411)) ([ccbec15](https://github.com/developmentseed/titiler-cmr/commit/ccbec1534f29d9b6d02c49d8a647db0094c36aa2)), closes [#383](https://github.com/developmentseed/titiler-cmr/issues/383)
* read a granule's files when its file names match none of them ([#415](https://github.com/developmentseed/titiler-cmr/issues/415)) ([fdfb38f](https://github.com/developmentseed/titiler-cmr/commit/fdfb38f02f2bfb3a122723233f4f8d5b9076bd48)), closes [#387](https://github.com/developmentseed/titiler-cmr/issues/387)
* reject an items_limit below 1 with 422 ([#408](https://github.com/developmentseed/titiler-cmr/issues/408)) ([828aadf](https://github.com/developmentseed/titiler-cmr/commit/828aadf663b0a3e73b9ad0b82ebd93f44a553b91)), closes [#391](https://github.com/developmentseed/titiler-cmr/issues/391)
* send an open interval's .. start or end to CMR as empty ([#412](https://github.com/developmentseed/titiler-cmr/issues/412)) ([cd6e8a8](https://github.com/developmentseed/titiler-cmr/commit/cd6e8a87993f1a281192131b16c45f7f7b591715)), closes [#379](https://github.com/developmentseed/titiler-cmr/issues/379)


### Documentation

* add information on enabling trace export backend for AWS ([#407](https://github.com/developmentseed/titiler-cmr/issues/407)) ([ae2e92c](https://github.com/developmentseed/titiler-cmr/commit/ae2e92c90d89c96764f913f57ef20384587777bd))
* say /granules returns granule objects for f=json ([#409](https://github.com/developmentseed/titiler-cmr/issues/409)) ([7c2c7ef](https://github.com/developmentseed/titiler-cmr/commit/7c2c7ef7d563e28cf792b4a9cca73edd2ec18d0f)), closes [#390](https://github.com/developmentseed/titiler-cmr/issues/390)

## [1.2.0](https://github.com/developmentseed/titiler-cmr/compare/v1.1.9...v1.2.0) (2026-12-15)


### Features

* additional spectral index colormaps for HLS ([#388](https://github.com/developmentseed/titiler-cmr/issues/388)) ([1b82661](https://github.com/developmentseed/titiler-cmr/commit/1b826618556e567f41a0b96112f4659d3ab06921))


### Bug Fixes

* **deps:** return 422 (Unprocessable Content) instead of 500 from /statistics for a feature with a null geometry (titiler 2.5.0) ([0d19674](https://github.com/developmentseed/titiler-cmr/commit/0d1967492482d7ea558cba0a73cb21f638a4803a))
* **deps:** return empty statistics instead of 204 from /statistics for a feature without granules (titiler 2.5.0) ([0d19674](https://github.com/developmentseed/titiler-cmr/commit/0d1967492482d7ea558cba0a73cb21f638a4803a))

## [1.1.9](https://github.com/developmentseed/titiler-cmr/compare/v1.1.8...v1.1.9) (2026-12-10)


### Bug Fixes

* keep no-step timeseries steps within the temporal range ([#353](https://github.com/developmentseed/titiler-cmr/issues/353)) ([6ead595](https://github.com/developmentseed/titiler-cmr/commit/6ead59501e7ef6549de9a3d1e367fd594c33beb7))
* return 400 for a malformed temporal used by sel {datetime} ([#374](https://github.com/developmentseed/titiler-cmr/issues/374)) ([9257655](https://github.com/developmentseed/titiler-cmr/commit/92576559adf3c03996dfb5a45eb149b3f6aa02b9)), closes [#358](https://github.com/developmentseed/titiler-cmr/issues/358)
* return 400 when sel uses {datetime} with open-start temporal ([#385](https://github.com/developmentseed/titiler-cmr/issues/385)) ([150c293](https://github.com/developmentseed/titiler-cmr/commit/150c2935efae9accae6a76210c55c6649ac5b15a)), closes [#380](https://github.com/developmentseed/titiler-cmr/issues/380)
* send the timeseries GIF as one response body ([#375](https://github.com/developmentseed/titiler-cmr/issues/375)) ([fcdf577](https://github.com/developmentseed/titiler-cmr/commit/fcdf577fd56203fbabf218a859d1a8f43fc7053e))


### Performance Improvements

* ask CMR for granules in fewer requests ([#389](https://github.com/developmentseed/titiler-cmr/issues/389)) ([c09d237](https://github.com/developmentseed/titiler-cmr/commit/c09d237e92dcccc4359271a77340c631e362cab7)), closes [#331](https://github.com/developmentseed/titiler-cmr/issues/331)

## [1.1.8](https://github.com/developmentseed/titiler-cmr/compare/v1.1.7...v1.1.8) (2026-12-02)


### Bug Fixes

* run the deploy env script in titiler-cmr's project ([#371](https://github.com/developmentseed/titiler-cmr/issues/371)) ([14a8e4b](https://github.com/developmentseed/titiler-cmr/commit/14a8e4b40bfc4d183f738170f86731148b3c9b76)), closes [#370](https://github.com/developmentseed/titiler-cmr/issues/370)

## [1.1.7](https://github.com/developmentseed/titiler-cmr/compare/v1.1.6...v1.1.7) (2026-12-01)


### Bug Fixes

* add no-step timeseries steps for SingleDateTime granules ([#351](https://github.com/developmentseed/titiler-cmr/issues/351)) ([d41a32e](https://github.com/developmentseed/titiler-cmr/commit/d41a32e007c53da41adf66c9b7a02922c6f93299)), closes [#336](https://github.com/developmentseed/titiler-cmr/issues/336)
* encode WebP and JPEG 2000 tiles on Lambda ([#346](https://github.com/developmentseed/titiler-cmr/issues/346)) ([13e7d52](https://github.com/developmentseed/titiler-cmr/commit/13e7d521f9159b70f949b6e79c05fb379b096cfe)), closes [#343](https://github.com/developmentseed/titiler-cmr/issues/343)
* keep the synthesized template out of deploy logs ([#360](https://github.com/developmentseed/titiler-cmr/issues/360)) ([98065dd](https://github.com/developmentseed/titiler-cmr/commit/98065ddc3bad3d95fcf620392bd11caa8b5eb9a6))
* leave out empty steps in timeseries statistics ([#347](https://github.com/developmentseed/titiler-cmr/issues/347)) ([bac5632](https://github.com/developmentseed/titiler-cmr/commit/bac563222722b60e32fd76ac8ca1b784f04c4de4))
* move sync code in async endpoints off of the event loop ([#326](https://github.com/developmentseed/titiler-cmr/issues/326)) ([c49850c](https://github.com/developmentseed/titiler-cmr/commit/c49850cd88b721a4c79b74e3afa169c626740e92))
* read a temporal datetime without a UTC offset as UTC ([#357](https://github.com/developmentseed/titiler-cmr/issues/357)) ([6a1553f](https://github.com/developmentseed/titiler-cmr/commit/6a1553f0a48161ec44340371e766e5408462c2d0))
* skip the dataset cache write when the cache is disabled ([#329](https://github.com/developmentseed/titiler-cmr/issues/329)) ([a12b9fd](https://github.com/developmentseed/titiler-cmr/commit/a12b9fd5657cc93c75a7078a0d19ad9d9099cb74))

## [1.1.6](https://github.com/developmentseed/titiler-cmr/compare/v1.1.5...v1.1.6) (2026-11-18)


### Bug Fixes

* count output size in xarray timeseries steps ([eaa37de](https://github.com/developmentseed/titiler-cmr/commit/eaa37de8c5979a27a0ec18dd694d381cb194fd0c))
* forward GIF width and height to every step ([2865648](https://github.com/developmentseed/titiler-cmr/commit/2865648ccfd37a69b66cf9ef2c209987323c52a0))
* size rasterio timeseries steps by output size ([fd455b0](https://github.com/developmentseed/titiler-cmr/commit/fd455b0f7d9f255ed1303700e49ea2d30454a3a2)), closes [#214](https://github.com/developmentseed/titiler-cmr/issues/214)


### Documentation

* describe how timeseries requests are sized ([675eb88](https://github.com/developmentseed/titiler-cmr/commit/675eb881ecc081d19fa86c4df48428e41153a945))

## [1.1.5](https://github.com/developmentseed/titiler-cmr/compare/v1.1.4...v1.1.5) (2026-11-10)


### Bug Fixes

* apply timeseries filters to every step ([#300](https://github.com/developmentseed/titiler-cmr/issues/300)) ([ef762ed](https://github.com/developmentseed/titiler-cmr/commit/ef762ed469858619be91852825bb42c0cd7e8c84)), closes [#287](https://github.com/developmentseed/titiler-cmr/issues/287)
* check for x/y dimensions when evaluating xarray compatibility ([#208](https://github.com/developmentseed/titiler-cmr/issues/208)) ([46d9c2c](https://github.com/developmentseed/titiler-cmr/commit/46d9c2c360c2e61e226d54e4bc14ae60b1ca01a5))
* drop the 5s timeout on timeseries tilejson steps ([#304](https://github.com/developmentseed/titiler-cmr/issues/304)) ([af2a38c](https://github.com/developmentseed/titiler-cmr/commit/af2a38cabcc6fa1d9e708e3d90ffe9fec4c62f89)), closes [#302](https://github.com/developmentseed/titiler-cmr/issues/302)
* retry granule reads after a transient HTTP error ([#306](https://github.com/developmentseed/titiler-cmr/issues/306)) ([f39065a](https://github.com/developmentseed/titiler-cmr/commit/f39065a9a6d319f33f1b14bdc639afb61647510f))
* skip the timeseries size check for zero steps ([#301](https://github.com/developmentseed/titiler-cmr/issues/301)) ([36d77d5](https://github.com/developmentseed/titiler-cmr/commit/36d77d591bb540439b6cb980963b93e657eaf2a5)), closes [#294](https://github.com/developmentseed/titiler-cmr/issues/294)


### Documentation

* point the README CI badge at this repo ([#286](https://github.com/developmentseed/titiler-cmr/issues/286)) ([1a38224](https://github.com/developmentseed/titiler-cmr/commit/1a382243853a944ec39d1393c8b3678030386338))

## [1.1.4](https://github.com/developmentseed/titiler-cmr/compare/v1.1.3...v1.1.4) (2026-10-29)


### Bug Fixes

* **compatibility:** report both readers' errors ([c823ecf](https://github.com/developmentseed/titiler-cmr/commit/c823ecf8c2a8d8829ccb622f0e11d4211b34804a)), closes [#261](https://github.com/developmentseed/titiler-cmr/issues/261)
* format CMR coordinates without scientific notation ([#266](https://github.com/developmentseed/titiler-cmr/issues/266)) ([78bdf2a](https://github.com/developmentseed/titiler-cmr/commit/78bdf2ad6871ef495f9e24d0b52a83a8a93c9757)), closes [#265](https://github.com/developmentseed/titiler-cmr/issues/265)
* **lambda:** pass the OTLP session to the exporter ([377ad6f](https://github.com/developmentseed/titiler-cmr/commit/377ad6f95f76b6ca43305020bc342e4c93ad5908))
* **query:** report CMR failures as CMR's, not ours ([#267](https://github.com/developmentseed/titiler-cmr/issues/267)) ([5becbab](https://github.com/developmentseed/titiler-cmr/commit/5becbab10146791be9fb714565f532b0a94aef3e)), closes [#259](https://github.com/developmentseed/titiler-cmr/issues/259)
* return 400 for unknown or misaligned variables ([de588ac](https://github.com/developmentseed/titiler-cmr/commit/de588ac56f1cb2286b756842119779dbebcd99bf))
* return 400 with hint for more expression errors ([5465099](https://github.com/developmentseed/titiler-cmr/commit/546509935e288b983659784304f70580b3c18751))
* return 422 for malformed bounding_box ([#264](https://github.com/developmentseed/titiler-cmr/issues/264)) ([6c7748b](https://github.com/developmentseed/titiler-cmr/commit/6c7748b41c7cabb8a8722511df7d80be2b9ecbff)), closes [#260](https://github.com/developmentseed/titiler-cmr/issues/260)
* **timeseries:** tolerate intervals with no valid pixels in /timeseries/statistics ([#196](https://github.com/developmentseed/titiler-cmr/issues/196)) ([de18d95](https://github.com/developmentseed/titiler-cmr/commit/de18d95c3ed3f212c559bcdd4e1d254f629263cc)), closes [#195](https://github.com/developmentseed/titiler-cmr/issues/195)
* **xarray:** make where() masking work in expressions ([3abe551](https://github.com/developmentseed/titiler-cmr/commit/3abe55139efa6107f073aad7404e8b78ac08c7ba))
* **xarray:** mask pixels where any variable is nan ([124b37e](https://github.com/developmentseed/titiler-cmr/commit/124b37e55c833ecd75b91373551ce9dd053c2a51))

## [1.1.3](https://github.com/developmentseed/titiler-cmr/compare/v1.1.2...v1.1.3) (2026-09-22)


### Bug Fixes

* add granule_ur to compatibility params and response ([#205](https://github.com/developmentseed/titiler-cmr/issues/205)) ([988f356](https://github.com/developmentseed/titiler-cmr/commit/988f3566882ecfd05f9a2aaf38ad4a00331c4dd0))
* **deps:** upgrade otel instrumentation packages ([#217](https://github.com/developmentseed/titiler-cmr/issues/217)) ([be16dd0](https://github.com/developmentseed/titiler-cmr/commit/be16dd0c32173647e06b5f242fa7a6a4d2500980))


### Documentation

* add categorical statistics examples ([#215](https://github.com/developmentseed/titiler-cmr/issues/215)) ([07c0414](https://github.com/developmentseed/titiler-cmr/commit/07c0414c26109106e7eb7561b5bf1bb71f5106b3)), closes [#213](https://github.com/developmentseed/titiler-cmr/issues/213)

## [1.1.2](https://github.com/developmentseed/titiler-cmr/compare/v1.1.1...v1.1.2) (2026-06-18)


### Bug Fixes

* install titiler 2.0.5 to avoid missing httpx dependency ([#202](https://github.com/developmentseed/titiler-cmr/issues/202)) ([d037522](https://github.com/developmentseed/titiler-cmr/commit/d0375220595941551e780ec399d2acdd8ce52488))

## [1.1.1](https://github.com/developmentseed/titiler-cmr/compare/v1.1.0...v1.1.1) (2026-06-17)


### Bug Fixes

* improve CMR query logging and error response, increase default timeout to 20s ([#201](https://github.com/developmentseed/titiler-cmr/issues/201)) ([4533a1c](https://github.com/developmentseed/titiler-cmr/commit/4533a1c46bd82731a97d6a2f404cc341221b98c2))
* upgrade dependencies for security patches ([#198](https://github.com/developmentseed/titiler-cmr/issues/198)) ([e6e44f1](https://github.com/developmentseed/titiler-cmr/commit/e6e44f19781ae4db56eb81a8cedd39ac3ec0d9a5))

## [1.1.0](https://github.com/developmentseed/titiler-cmr/compare/v1.0.4...v1.1.0) (2026-06-10)


### Features

* add group inspection to compatibility endpoint ([#186](https://github.com/developmentseed/titiler-cmr/issues/186)) ([50162a7](https://github.com/developmentseed/titiler-cmr/commit/50162a7d0b174df2f8ac424bfc6ae062e9c5e5c6))


### Bug Fixes

* do not ignore case when parsing expressions ([#188](https://github.com/developmentseed/titiler-cmr/issues/188)) ([c3b6dae](https://github.com/developmentseed/titiler-cmr/commit/c3b6dae985c0bd800d84c51916a4f69a67e47bff))

## [1.0.4](https://github.com/developmentseed/titiler-cmr/compare/v1.0.3...v1.0.4) (2026-05-29)


### Bug Fixes

* better async request handling in timeseries endpoints ([#178](https://github.com/developmentseed/titiler-cmr/issues/178)) ([378a8da](https://github.com/developmentseed/titiler-cmr/commit/378a8daceb624ed34e659afdd9449ea49cd79230))
* upgrade dependencies ([#182](https://github.com/developmentseed/titiler-cmr/issues/182)) ([e064628](https://github.com/developmentseed/titiler-cmr/commit/e0646282033c5d59fecb3e453c2d1e349b824489))

## [Unreleased]

## [v1.0.2]

### Changed

- Switched to BatchSpanProcessor for exporting OTEL traces to XRay

## [v1.0.1]

### Changed

- Migrated build backend from `pdm-pep517` to `hatchling` + `uv-dynamic-versioning` for SCM-based
  versioning.

### Fixed

- Fixed /docs redirect for root path scenario
- Fixed /timeseries logging bug

## [v1.0.0]

### Added

- Restructure API into two separate backends with distinct route prefixes:
  `/xarray` for NetCDF/HDF5 datasets (via xarray) and `/rasterio` for
  multi-band raster files (via rio-tiler/GDAL)
- `orbit_number` query parameter for filtering granules by orbit number
- Multi-variable visualization support in xarray backend
- Legacy route redirects (`titiler/cmr/legacy.py`) for backwards compatibility
  with old API paths and parameter names
- Architecture documentation (`docs/architecture.md`)
- Earthdata Login (EDL) based S3 direct access: bearer token fetched from the
  EDL token endpoint and auto-refreshed before expiry; temporary per-DAAC S3
  credentials cached for 50 minutes; falls back to HTTPS with
  `Authorization: Bearer` when S3 direct access is unavailable
  ([#112](https://github.com/developmentseed/titiler-cmr/pull/112))
- Update deployment application to add EARTHDATA_USERNAME and EARTHDATA_PASSWORD
  to Lambda environment
  ([#120](https://github.com/developmentseed/titiler-cmr/pull/120))
- Multiple additional CMR Granule Search parameters:
  - `skipcovered`: skip granules whose footprint is already fully covered by previously-selected granules
  - `coverage_tolerance`: spatial buffer (degrees) for coverage checks; defaults differ by backend (xarray: 0.0, rasterio: 0.01)
  - `exitwhenfull`: stop fetching granules once the requested area is fully covered (default: true)
  - `f` (on `/granules` endpoints): response format — `json` (default list) or `geojson` (FeatureCollection with footprints)
  - `cloud_cover`: filter granules by cloud cover percentage range
  - `attribute`: filter by additional CMR granule attributes
  - `sort_key`: control CMR result ordering
- Multi-variable xarray support: `variables` parameter (plural) accepts repeated values (e.g., `variables=sst&variables=precip`)
- GeoJSON output format for `/granules` endpoints via `f=geojson`, returning granule spatial footprints as a FeatureCollection
- Automatic expression translation: expressions using named assets or xarray variables (e.g., `B04/B03`, `sst/error`) are automatically rewritten to positional band references (`b1/b2`) required by rio-tiler ≥ 9
- Xarray backend uses [obstore](https://github.com/developmentseed/obstore) and [obspec-utils](https://github.com/developmentseed/obspec-utils) for cloud-native dataset loading, replacing fsspec
- Migration guide (`docs/migration.md`) documenting breaking changes and upgrade paths from pre-1.0 API

### Fixed

- Fix the missing parameter error message "`indexes` must be provided if not
  providing `bands_regex` and `bands`". The
  [alias](https://fastapi.tiangolo.com/tutorial/query-params-str-validations/#alias-parameters)
  for the `indexes` parameter is `bidx`, so the `bidx` parameter is what is
  missing from the parameter string.
  ([#101](https://github.com/developmentseed/titiler-cmr/pull/101))
- Fix rasterio/GDAL environment inheritence when using multithreaded reads
  ([#91](https://github.com/developmentseed/titiler-cmr/issues/91))
- Fix `get_concept_id_umm` function to raise 404, not 400, when there is no
  concept found for the given concept ID
  ([#113](https://github.com/developmentseed/titiler-cmr/issues/113))
- Fix response when `temporal` parameter is not supplied for datetime
  interpolation, such that the response status is 400, not 500
  ([#122](https://github.com/developmentseed/titiler-cmr/issues/122))

### Changed

- Backend selection moved from `?backend=` query parameter to URL prefix
  (`/xarray/` or `/rasterio/`); the old `?backend=` parameter is accepted by
  legacy redirects for backwards compatibility, defaulting to rasterio when absent
- `variable` (singular) renamed to `variables` (plural) for xarray backend;
  old name still accepted via redirect
- S3 authentication is now exclusively via Earthdata Login bearer tokens and
  per-DAAC temporary S3 credentials; AWS IAM / role-based access is no longer used
- Full backwards compatibility with pre-1.0 API: old root-level paths
  automatically redirect (301/308) to the appropriate backend prefix, with
  parameter renames (`concept_id`, `datetime`, `bands_regex`, `variable`)
  applied transparently during redirect
- `concept_id` query parameter renamed to `collection_concept_id` to align
  with CMR naming; old name still accepted via redirect
- `datetime` query parameter renamed to `temporal` to align with CMR standard;
  old name still accepted via redirect
- `bands_regex` query parameter renamed to `assets_regex`; old name still
  accepted via redirect
- CMR granule search now uses `granules.umm_json` format instead of
  `granules.json`
- Timeseries logic extracted from `factory.py` into `titiler/cmr/timeseries.py`
- Simplify function `get_geojson_bounds` and add illustrative examples to its
  docstring ([#115](https://github.com/developmentseed/titiler-cmr/issues/115))
- Upgraded to titiler>=2.0,<3 and rio-tiler>=9.0,<10
- Refactored all settings for the API and deployment into titiler/cmr/settings.py

## [v0.3.1]

### Added
- feat: support custom bootstrap qualifier by @ividito in #99
- feat: add permission boundary support by @ividito in #100

## [v0.3.0]

### Added

- interpolate {datetime} in if sel includes {dim}={datetime} ([#78](https://github.com/developmentseed/titiler-cmr/pull/78))
- /compatibility and /concept_metadata endpoints ([#80](https://github.com/developmentseed/titiler-cmr/pull/80))
- add dataset statistics to /compatibility endpoint output for xarray datasets ([#80](https://github.com/developmentseed/titiler-cmr/pull/82))

- export traces to X-Ray from AWS Lambda ([#81](https://github.com/developmentseed/titiler-cmr/pull/81))

### Fixed

- Fix bands + indexes + bands_regex logic ([#89](https://github.com/developmentseed/titiler-cmr/pull/89))
- DRY out the AWS credential logic in backend.py ([#93](https://github.com/developmentseed/titiler-cmr/pull/93))

### Changed

- Switch from a zip package to a containerized Lambda function ([#81](https://github.com/developmentseed/titiler-cmr/pull/81))

## [v0.2.0]

### Fixed

- Upgrade to Python 3.12 runtime to avoid dependency build errors

### Added

- Add OTEL traces
- Upgrade to titiler v0.23. and add more logging statements to help track performance ([#71](https://github.com/developmentseed/titiler-cmr/pull/71))

## [v0.1.5]

### Fixed

- Allow POST requests from cross-origin clients ([#60](https://github.com/developmentseed/titiler-cmr/pull/60))

- Handle case where `ResolutionAndCoordinateSystem` is not available for calculating time series request size ([#62](https://github.com/developmentseed/titiler-cmr/pull/62))

- Pin geojson-pydantic to >=2.0.0,<3.0 (previously was >=1.1.1) and fixed iteration of `FeatureCollection` ([#68](https://github.com/developmentseed/titiler-cmr/pull/68))

### Changed

- Add `s3_auth_strategy` and `aws_request_payer` to `AppSettings`: <https://github.com/developmentseed/titiler-cmr/pull/58>

## [v0.1.4]

### Added

- Added support for `sel` and `sel_method` parameters: <https://github.com/developmentseed/titiler-cmr/pull/52>
- Add HLS tile configuration documentation: <https://github.com/developmentseed/titiler-cmr/pull/45>

### Fixed

### Changed

- Added github workflow for deploying to a dev stack: <https://github.com/developmentseed/titiler-cmr/pull/51>
- Modifications to github workflow to support deployment via [github.com/NASA-IMPACT/veda-deploy](https://github.com/NASA-IMPACT/veda-deploy): <https://github.com/developmentseed/titiler-cmr/pull/47>, <https://github.com/developmentseed/titiler-cmr/pull/48>
- Modifications to deployment environment variables `STAGE` and `AWS_REQUEST_PAYER` via `additional_env` in `StackSettings`: <https://github.com/developmentseed/titiler-cmr/pull/55>

## [v0.1.3]

### Added

- Time series API limits

## [0.1.2]

### Added

- Support for `/timeseries` endpoints ([#33](https://github.com/developmentseed/titiler-cmr/pull/33))

## [0.1.1]

### Added

- Add `/bbox`, `/feature`, and `/statistics` endpoints ([#30](https://github.com/developmentseed/titiler-cmr/pull/30))

## [0.1.1]

### Added

- Ability to run locally with Earthdata authentication ([#28](https://github.com/developmentseed/titiler-cmr/pull/28))

[Unreleased]: <https://github.com/developmentseed/titiler-cmr/compare/v1.0.2..develop>
[v1.0.2]: <https://github.com/developmentseed/titiler-cmr/compare/v1.0.1..v1.0.2>
[v1.0.1]: <https://github.com/developmentseed/titiler-cmr/compare/v1.0.0..v1.0.1>
[v1.0.0]: <https://github.com/developmentseed/titiler-cmr/compare/v0.3.1..v1.0.0>
[v0.3.1]: <https://github.com/developmentseed/titiler-cmr/compare/v0.3.0..v0.3.1>
[v0.3.0]: <https://github.com/developmentseed/titiler-cmr/compare/v0.2.0..v0.3.0>
[v0.2.0]: <https://github.com/developmentseed/titiler-cmr/compare/v0.1.5..v0.2.0>
[v0.1.5]: <https://github.com/developmentseed/titiler-cmr/compare/v0.1.4..v0.1.5>
[v0.1.4]: <https://github.com/developmentseed/titiler-cmr/compare/v0.1.3..v0.1.4>
[v0.1.3]: <https://github.com/developmentseed/titiler-cmr/compare/v0.1.2..0.1.3>
[0.1.2]: <https://github.com/developmentseed/titiler-cmr/compare/0.1.1..0.1.2>
[0.1.1]: <https://github.com/developmentseed/titiler-cmr/compare/0.1.0..0.1.1>
