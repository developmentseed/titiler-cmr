<p align="center">
  <img width="500" src="./titiler-cmr.png"/>
  <p align="center">A modern dynamic tile server with a NASA CMR backend built on top of FastAPI and Rasterio/GDAL.</p>
</p>

<p align="center">
  <a href="https://github.com/developmentseed/titiler-cmr/actions/workflows/ci.yml" target="_blank">
      <img src="https://github.com/developmentseed/titiler-cmr/actions/workflows/ci.yml/badge.svg" alt="Test">
  </a>
  <a href="https://github.com/developmentseed/titiler-cmr/blob/main/LICENSE" target="_blank">
      <img src="https://img.shields.io/github/license/developmentseed/titiler-cmr.svg" alt="License">
  </a>
</p>

# titiler-cmr

An API for creating image tiles from CMR queries.

See also the [API documentation](https://staging.openveda.cloud/api/titiler-cmr/api.html).

## Features

- Render tiles from assets discovered via queries to [NASA's CMR](https://cmr.earthdata.nasa.gov/search)
- Two backends: **xarray** (`/xarray`) for NetCDF/HDF5 datasets and **rasterio** (`/rasterio`) for GeoTIFF/COG assets
- `/compatibility` helps inspect sample granules, including optional `granule_ur`, `group`, and `skip_variable_statistics` controls plus lightweight spatial group discovery for hierarchical HDF5 and NetCDF assets. Each variable reports its `dims` and whether it is `tileable`.
- Timeseries endpoints for generating GIFs, statistics, and tilejsons across a temporal range
- Queries CMR directly via the [granule search API](https://cmr.earthdata.nasa.gov/search/site/docs/search/api.html)
- Built on top of [titiler](https://github.com/developmentseed/titiler)
- Multiple projections support (see [TileMatrixSets](https://www.ogc.org/standards/tms)) via [`morecantile`](https://github.com/developmentseed/morecantile).
- JPEG / JP2 / PNG / WEBP / GTIFF / NumpyTile output format support
- Automatic OpenAPI documentation (FastAPI builtin)
- Example of AWS Lambda / ECS deployment (via CDK)

## Installation

To install from sources and run for development, [install `uv`](https://docs.astral.sh/uv/getting-started/installation/) then:

```bash
git clone https://github.com/developmentseed/titiler-cmr.git
cd titiler-cmr

uv sync --all-extras
```

## Authentication for data read access

`titiler-cmr` can read data either over `HTTP` (external) or directly from `AWS S3` (direct) depending on the app configuration.
The behavior is controlled by environment variables (or a `.env` file) read by `EarthdataSettings` and `ApiSettings` in [`titiler/cmr/settings.py`](https://github.com/developmentseed/titiler-cmr/blob/main/titiler/cmr/settings.py).

### Direct from S3

When running in an AWS context (e.g., Lambda), you should configure the
application to access the data directly from `S3`. You can do this in two ways:

- **Option 1:** Configure an AWS IAM role for your runtime environment that has
  read access to the NASA buckets so that `rasterio/GDAL` can find the AWS
  credentials when reading data.
- **Option 2:** Set the `TITILER_CMR_EARTHDATA_USERNAME`, `TITILER_CMR_EARTHDATA_PASSWORD`, and
  `TITILER_CMR_EARTHDATA_S3_DIRECT_ACCESS=true` environment variables so that temporary AWS
  credentials can be retrieved for reading from the relevant NASA buckets.

> [!IMPORTANT]
>
> Direct S3 access configuration will only work if the application is running in
> the same AWS region as the data are stored!

> [!NOTE]
>
> To avoid placing heavy load on the endpoints that issue temporary AWS (S3)
> credentials, and to improve Lambda performance, such credentials are fetched
> only when necessary, and are held in a cache (keyed by the endpoint URL), and
> are automatically refreshed 5 minutes prior to their expiration (as a
> freshness leeway).
>
> However, this caching occurs on a per-Lambda basis. That is, each Lambda
> function maintains its own cache, so the load on the credentials enpoints is
> still greater than necessary. Each Lambda must repopulate its cache upon cold
> start (but the cache is maintained across warm starts).
>
> Therefore, we plan to explore the use of a distributed cache to be shared
> across all Lambda instances to not only absolutely minimize our load on the
> endpoints, but also to improve overall Lambda performance by avoiding having
> every Lambda fetch credentials for the same endpoints. Further, a distributed
> cache would be unaffected by Lambda cold starts, so even a cold-starting
> Lambda would avoid the need to fetch credentials that are already in the
> cache.

### External access

When running outside of the AWS context (e.g. locally) you will need to configure the application to access data over `HTTP`.
You can do this by creating an Earthdata account, configuring your `.netrc` file with your Earthdata login credentials (which GDAL will find when trying to access data over the network), and setting a few environment variables:

```bash
# environment variables for GDAL to read data from NASA over HTTP
export GDAL_DISABLE_READDIR_ON_OPEN=YES
export CPL_VSIL_CURL_USE_HEAD=FALSE
export GDAL_HTTP_COOKIEFILE=/tmp/cookies.txt
export GDAL_HTTP_COOKIEJAR=/tmp/cookies.txt
export EARTHDATA_USERNAME={your earthdata username}
export EARTHDATA_PASSWORD={your earthdata password}

# write your .netrc file to the home directory
echo "machine urs.earthdata.nasa.gov login ${EARTHDATA_USERNAME} password ${EARTHDATA_PASSWORD}" > ~/.netrc
```

> [!NOTE]
> See [NASA's docs](https://urs.earthdata.nasa.gov/documentation/for_users/data_access/curl_and_wget) for details

## Docker deployment

You can run the application in a docker container using the `docker-compose.yml`
file. The docker container is configured to use secrets for your Earthdata Login
credentials, so make sure the secrets exist by first running the following
script:

```bash
uv run scripts/write-secrets.py
```

The script will look for your Earthdata Login credentials in the following
places, in descending order of precedence:

- Exported `EARTHDATA_USERNAME` and `EARTHDATA_PASSWORD` environment variables
- A `.env.secrets` file
- A `.env` file
- A netrc file (defaults to `~/.netrc`, but can be set via `NETRC` environment
  variable)
- As a last resort, prompts for input

If you ever change your credentials, rerun the script to repopulate the secrets.
Once the secrets are generated, you can start the application as follows:

```bash
docker compose up --build
```

The application will be available at this address: [http://localhost:8081/api.html](http://localhost:8081/api.html)

## Local deployment

To run the application directly in your local environment, configure the application to access data over `HTTP` then run it using `uvicorn`:

```bash
uv run uvicorn titiler.cmr.main:app --reload --log-level info
```

The application will be available at this address: [http://localhost:8000/api.html](http://localhost:8000/api.html)

## Deployment to AWS via `veda-deploy`

Deployment to AWS is currently triggered using [veda-deploy](https://github.com/NASA-IMPACT/veda-deploy). veda-deploy checks out this repo as a submodule and then executes [.github/actions/cdk-deploy/action.yml](https://github.com/developmentseed/titiler-cmr/blob/main/.github/actions/cdk-deploy/action.yml) (see also: [veda-deploy/.github/workflows/deploy.yml](https://github.com/NASA-IMPACT/veda-deploy/blob/dev/.github/workflows/deploy.yml)). For more details, please review the [veda-deploy README section on adding new components](https://github.com/NASA-IMPACT/veda-deploy/tree/dev?tab=readme-ov-file#add-new-components).

### Environment Variables

Environment variables for the `veda-deploy` deployment should be configured in the `veda-deploy` environment-specific AWS Secret. See also [these instructions](https://github.com/NASA-IMPACT/veda-deploy/tree/dev?tab=readme-ov-file#store-env-configuration-in-aws-secrets-manager). The variables in the AWS Secret will be written to an `.env` file and used by the CDK deployment. All settings are defined in [`titiler/cmr/settings.py`](https://github.com/developmentseed/titiler-cmr/blob/main/titiler/cmr/settings.py): `StackSettings` controls CDK infrastructure (stack name, memory, timeout, etc.), `EarthdataSettings` and `ApiSettings` are read by both the CDK (to set Lambda environment variables) and the Lambda runtime itself.

The environment variables which should be set in the `veda-deploy` AWS secret are:

- `TITILER_CMR_EARTHDATA_USERNAME=<your earthdata username>`
- `TITILER_CMR_EARTHDATA_PASSWORD=<your earthdata password>`
- `TITILER_CMR_EARTHDATA_S3_DIRECT_ACCESS=true`
- `TITILER_CMR_ROOT_PATH=/api/titiler-cmr`
- `TITILER_CMR_AWS_REQUEST_PAYER=requester`

### Lambda concurrency

By default, the Lambda function has no concurrency limit of its own and shares the AWS account's unreserved concurrency with other functions. To reserve concurrent executions for it, set `MAX_CONCURRENT` in one of these ways:

- **The `cdk-deploy` action**: pass the `max_concurrent` input. It overrides the AWS secret.
- **The `veda-deploy` AWS secret**: add `MAX_CONCURRENT=<number>`. All `veda-deploy` components share this secret, so any other component that reads `MAX_CONCURRENT` gets the same value.
- **The `deploy-dev` workflow**: set the `MAX_CONCURRENT` variable in this repository's `dev` GitHub environment.
- **A local CDK deployment**: set the `MAX_CONCURRENT` environment variable.

The number is both a reservation and a cap:

- Lambda throttles requests above it. Most time series requests invoke the function again for each time step, so a low number can make large time series requests fail.
- The reserved executions are not available to other functions in the account. AWS requires at least 100 executions to stay unreserved, and the deployment fails if the number would leave fewer.
- `0` stops the function from running at all.

To see the number a deployed function has, and the account's limit:

```bash
aws lambda get-function-concurrency --function-name <function name>
aws lambda get-account-settings
```

CloudWatch has no metric for the reserved number, but the function's `ConcurrentExecutions` and `Throttles` metrics show how close it gets to the cap.

### Deployment to a development/test instance

You can trigger a deploy to a "dev" stack (cloudformation stack name should be `titiler-cmr-dev`) in the VEDA SMCE account by labeling a PR with the "deploy-dev" tag. This stack is intended for testing new features.

### Local CDK synth validation

To validate that the CDK app still synthesizes locally without using real secrets, run:

```bash
./scripts/test-cdk-synth.sh
```

The script installs the deployment dependencies, installs the local CDK CLI from `infrastructure/aws/package-lock.json`, and synthesizes the stack with placeholder Earthdata credentials. Override any environment variable if you want to test a different configuration, for example:

```bash
STAGE=staging TITILER_CMR_ROOT_PATH=/api/titiler-cmr ./scripts/test-cdk-synth.sh
```

## Contribution & Development

See [CONTRIBUTING.md](https://github.com/developmentseed/titiler-cmr/blob/develop/CONTRIBUTING.md)

## License

See [LICENSE](https://github.com/developmentseed/titiler-cmr/blob/develop/LICENSE)

## Authors

Created by [Development Seed](<http://developmentseed.org>)

See [contributors](https://github.com/developmentseed/titiler-cmr/graphs/contributors) for a listing of individual contributors.

## Changes

See [CHANGELOG.md](https://github.com/developmentseed/titiler-cmr/blob/main/CHANGELOG.md).

