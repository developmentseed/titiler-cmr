# syntax=docker/dockerfile:1

# Builds the Lambda bundle (/asset), which CDK copies out of the final image.
#
# The stages are split so that a cached build reruns only what a change
# affects. Each stage reads only the inputs it needs, and they run from the
# least often changed (gdal-builder: the GDAL compile) to the most often
# changed (project: titiler-cmr itself). reqs sits between the lock file and
# the dependency install: every release changes uv.lock and pyproject.toml,
# but not what reqs exports, so the install stays cached.
#
# A step that reads titiler/ belongs in project. In an earlier stage, every
# code change would rerun that stage from the step onward.

ARG GDAL_VERSION=3.12.1

# ── lambda-base: the Lambda image ─────────────────────────────────────────────
# The Lambda image that the other Lambda stages build from, and the source of
# the libcurl that GDAL builds against. The image's Amazon Linux release, not
# the date in its tag, decides the versions of the libraries that
# bundle-builder installs and copies into the bundle.
FROM public.ecr.aws/lambda/python:3.12.2026.12.11.01@sha256:d64fb2d8c574a3bdf76e6d1c56a419fe4f955d459d881a995f390b9885ce8cc5 AS lambda-base

FROM ghcr.io/astral-sh/uv:0.13.14@sha256:c27ad011934a5ce853963fef628d402706dac38f6621bf9ccdae416e8fb225e8 AS uv

# ── gdal-builder: build minimal GDAL from source ──────────────────────────────
FROM public.ecr.aws/amazonlinux/amazonlinux:2023.12.20261210.0@sha256:1c4790c50f55b2e7b1640de5c0f064f76065d52f81182763b54f968853fc34a3 AS gdal-builder

# Fail the build when any command in a pipe fails, not only the last one.
SHELL ["/bin/bash", "-o", "pipefail", "-c"]

# GDAL must compile on the Lambda image's Amazon Linux version (e.g., 2023),
# because a library compiled on a later version needs a newer glibc and fails
# to load on Lambda. This check enforces it by failing the build when the
# versions differ. It compares each image's /etc/system-release-cpe up to the
# version, leaving out the release (e.g., 2027.0.20261204) that some versions
# add after it. Amazon Linux 2023's file omits the release, so a Lambda image
# on a later release leaves this check cached. A Lambda image with a different
# libcurl still reruns the GDAL compile, because GDAL builds against the
# Lambda image's libcurl.
COPY --from=lambda-base /etc/system-release-cpe /tmp/lambda-system-release-cpe
RUN want=$(cut -d: -f1-6 /tmp/lambda-system-release-cpe) \
    && got=$(cut -d: -f1-6 /etc/system-release-cpe) \
    && if [ "$got" != "$want" ]; then \
      echo "gdal-builder runs Amazon Linux ${got##*:}, but the Lambda image runs Amazon Linux ${want##*:}. Pin gdal-builder's amazonlinux image to a ${want##*:}.* tag." >&2; \
      exit 1; \
    fi

ARG GDAL_VERSION

RUN dnf install -y \
    gcc gcc-c++ make cmake \
    tar gzip \
    proj-devel \
    geos-devel \
    sqlite-devel \
    libcurl-devel \
    libjpeg-turbo-devel \
    libwebp-devel \
    libzstd-devel \
    openjpeg2-devel \
    libtiff-devel \
    && dnf clean all

# Pin libcurl to the Lambda runtime version. dnf may install a newer libcurl
# above; overwriting the .so files here ensures GDAL links against the same
# version that will be present in the Lambda execution environment.
COPY --from=lambda-base /usr/lib64/libcurl.so* /usr/lib64/

# Download, build, and install GDAL, then delete the source and the build tree
# in the same step, so that neither stays in the step's cached layer.
RUN curl -fsSL "https://github.com/OSGeo/gdal/releases/download/v${GDAL_VERSION}/gdal-${GDAL_VERSION}.tar.gz" \
    | tar -xz -C /tmp \
    && cmake \
    -S /tmp/gdal-${GDAL_VERSION} \
    -B /tmp/gdal-build \
    -DCMAKE_INSTALL_PREFIX=/opt/gdal \
    -DCMAKE_BUILD_TYPE=Release \
    -DGDAL_BUILD_OPTIONAL_DRIVERS=OFF \
    -DOGR_BUILD_OPTIONAL_DRIVERS=OFF \
    -DGDAL_ENABLE_DRIVER_GTiff=ON \
    -DGDAL_ENABLE_DRIVER_MEM=ON \
    -DGDAL_ENABLE_DRIVER_VRT=ON \
    -DGDAL_ENABLE_DRIVER_PNG=ON \
    -DGDAL_ENABLE_DRIVER_JPEG=ON \
    -DGDAL_ENABLE_DRIVER_WEBP=ON \
    -DGDAL_ENABLE_DRIVER_JP2OPENJPEG=ON \
    -DGDAL_USE_CURL=ON \
    -DGDAL_USE_PROJ=ON \
    -DGDAL_USE_GEOS=ON \
    -DGDAL_USE_TIFF_INTERNAL=ON \
    -DGDAL_USE_GEOTIFF_INTERNAL=ON \
    -DGDAL_USE_JPEG=ON \
    -DGDAL_USE_WEBP=ON \
    -DGDAL_USE_ZSTD=ON \
    -DGDAL_USE_OPENJPEG=ON \
    -DGDAL_USE_DEFLATE=OFF \
    -DGDAL_USE_HDF5=OFF \
    -DGDAL_USE_NETCDF=OFF \
    -DGDAL_USE_BLOSC=OFF \
    -DBUILD_TESTING=OFF \
    -DBUILD_APPS=OFF \
    && cmake --build /tmp/gdal-build -j"$(nproc)" \
    && cmake --install /tmp/gdal-build \
    && rm -rf /tmp/gdal-build "/tmp/gdal-${GDAL_VERSION}"


# ── reqs: the dependency set ──────────────────────────────────────────────────
# The dependency set, without the project. A release changes the project's
# version in uv.lock and pyproject.toml, but not the requirements file that
# this stage exports.
FROM lambda-base AS reqs
COPY --from=uv /uv /bin/
WORKDIR /tmp
COPY uv.lock pyproject.toml ./
# The Lambda runtime that app.py deploys, e.g., python3.12. The extensions and
# .pyc files built from this image load only on the same Python version.
ARG LAMBDA_RUNTIME
# Fail the build when this image's Python is not the runtime's, because the
# bundle would then fail every import on Lambda.
RUN python3 <<'EOF'
import os, sys
want = os.environ.get("LAMBDA_RUNTIME", "")
got = "python%d.%d" % sys.version_info[:2]
if got != want:
    sys.exit(f"image runs {got}, but the Lambda function runs {want or '(LAMBDA_RUNTIME unset)'}")
EOF

# The requirements, then the [tool.uv] tables of pyproject.toml, verbatim,
# without the [project] table that a release changes. bundle-builder installs
# in the folder that contains them, so uv applies those settings,
# exclude-newer included. The check fails the build when the extract's
# settings differ from pyproject.toml's, e.g., for a [tool.uv] header that the
# awk does not match, rather than installing without the cooldown.
RUN uv export --locked --no-editable --no-dev --extra lambda \
        --no-emit-project --format requirements.txt -o /requirements.txt \
    && mkdir /uv-settings \
    && awk '/^\[/{keep = ($0 ~ /^\[\[?tool\.uv[].]/)} keep' pyproject.toml \
       > /uv-settings/pyproject.toml \
    && python3 - pyproject.toml /uv-settings/pyproject.toml <<'EOF'
import sys, tomllib
want, got = (tomllib.load(open(p, "rb")).get("tool", {}).get("uv") for p in sys.argv[1:])
if got != want:
    sys.exit(f"the [tool.uv] extract differs from pyproject.toml's: {got!r} != {want!r}")
EOF


# ── bundle-builder: GDAL and the dependencies, assembled in /asset ────────────
FROM lambda-base AS bundle-builder
SHELL ["/bin/bash", "-o", "pipefail", "-c"]
COPY --from=uv /uv /bin/
COPY --from=gdal-builder /opt/gdal /opt/gdal

# The bundle's copies of these libraries come from the repository of
# lambda-base's Amazon Linux release (`rpm -q --provides system-release` in the
# image gives it), which can trail Amazon Linux's security fixes by a month or
# more. To take a fix sooner, upgrade only the fixed packages from a later
# release, e.g., 2023.12.20261204, in a step after this one, and remove that
# step once lambda-base is on that release:
#
#   RUN dnf -y --releasever=<release> upgrade <package> && dnf clean all
#
RUN dnf install -y \
    gcc gcc-c++ gcc-gfortran \
    patchelf \
    proj proj-devel \
    geos geos-devel \
    sqlite sqlite-devel \
    libcurl-devel \
    libjpeg-turbo libjpeg-turbo-devel \
    libwebp libwebp-devel \
    libzstd libzstd-devel \
    openjpeg2 openjpeg2-devel \
    libtiff libtiff-devel \
    libpng libpng-devel \
    && dnf clean all

WORKDIR /tmp

# The requirements and the [tool.uv] settings from reqs. BuildKit keys this
# copy on the files' content, so a release, which changes neither file, leaves
# the install below cached.
COPY --from=reqs /uv-settings/pyproject.toml /requirements.txt ./

# Build pydantic, rasterio, numpy, pillow, pyproj, and shapely from source.
# GDAL_CONFIG points rasterio's build at our minimal GDAL.
# NPY_BLAS/LAPACK_ORDER="" disables BLAS detection: numpy uses its bundled lapack_lite
# instead of OpenBLAS, saving ~42MB at the cost of linalg performance (acceptable for Lambda).
# Building from source for pillow, pyproj, and shapely links against system libs already
# bundled in shared.libs, eliminating their manylinux *.libs directories (~30MB total).
# --no-cache keeps uv's cache out of the cached layer.
RUN GDAL_CONFIG=/opt/gdal/bin/gdal-config \
    NPY_BLAS_ORDER="" \
    NPY_LAPACK_ORDER="" \
    uv pip install \
        --no-cache \
        --no-binary pydantic,rasterio,numpy,pillow,pyproj,shapely \
        --target /asset \
        -r requirements.txt

# Bundle PROJ data directory so pyproj can find CRS definitions at runtime.
# Source-built pyproj doesn't include data; it searches pyproj/proj_dir/share/proj/
# which mirrors the layout of the manylinux wheel.
# Only proj.db (CRS definitions) and proj.ini are needed — the hundreds of datum
# grid .tif files are for high-precision geodetic transforms we don't use.
RUN <<'EOF'
set -e
mkdir -p /asset/pyproj/proj_dir/share/proj
cp /usr/share/proj/proj.db /usr/share/proj/proj.ini /asset/pyproj/proj_dir/share/proj/
EOF

# Bundle libcurl from the unmodified Lambda runtime image so the version bundled
# here matches exactly what GDAL was compiled against in the gdal-builder stage.
COPY --from=lambda-base /usr/lib64/libcurl.so.4 /asset/libcurl.so.4

# Assemble all native library dependencies and fix their load paths:
# - Extension RPATHs → $ORIGIN/../shared.libs (rasterio, PIL, pyproj, shapely)
# - shared.libs: libgdal + all non-Lambda-runtime deps, RPATH → $ORIGIN so
#   libgdal finds libproj/libgeos/etc. within the directory at runtime
# - libexpat: required by libgdal at runtime
# - libgfortran/libquadmath: Fortran runtime for numpy's bundled lapack_lite
#   (no OpenBLAS needed — numpy uses lapack_lite instead, saving ~42MB)
# '$ORIGIN' stays in single quotes because the loader, not the shell, expands it.
# hadolint ignore=SC2016
RUN <<'EOF'
set -e
find /asset/rasterio -name '*.so*' -not -type l | xargs -I{} patchelf --set-rpath '$ORIGIN/../shared.libs' {}
find /asset/PIL      -name '*.so*' -not -type l | xargs -I{} patchelf --set-rpath '$ORIGIN/../shared.libs' {}
find /asset/pyproj   -name '*.so*' -not -type l | xargs -I{} patchelf --set-rpath '$ORIGIN/../shared.libs' {}
find /asset/shapely  -name '*.so*' -not -type l | xargs -I{} patchelf --set-rpath '$ORIGIN/../shared.libs' {}

mkdir -p /asset/shared.libs
cp -P /opt/gdal/lib64/libgdal.so* /asset/shared.libs/
cp -P \
    /usr/lib64/libproj.so* \
    /usr/lib64/libgeos.so* \
    /usr/lib64/libgeos_c.so* \
    /usr/lib64/libsqlite3.so* \
    /usr/lib64/libtiff.so* \
    /usr/lib64/libjpeg.so* \
    /usr/lib64/libwebp.so* \
    /usr/lib64/libzstd.so* \
    /usr/lib64/libopenjp2.so* \
    /usr/lib64/libpng16.so* \
    /usr/lib64/libjbig.so* \
    /asset/shared.libs/
find /asset/shared.libs -name '*.so*' -not -type l | xargs -I{} patchelf --set-rpath '$ORIGIN' {}

# Store each library once, under its soname, the name that binaries load it by.
# Lambda rejects a bundle whose unzipped size exceeds 262,144,000 bytes, and
# CDK's zip follows symlinks, storing a full copy of the file behind each one.
# Every link that `cp -P` kept would add a copy (libgdal three times), needlessly
# pushing the bundle toward that limit and leaving less room for new packages.
for lib in /asset/shared.libs/*; do
    [ -L "$lib" ] && continue
    soname=$(patchelf --print-soname "$lib")
    [ "$(basename "$lib")" = "$soname" ] || mv -f "$lib" "/asset/shared.libs/$soname"
done

find /asset/shared.libs -maxdepth 1 -type l -delete

cp /usr/lib64/libexpat.so.1 /asset/
find /usr/lib64 -maxdepth 1 \( -name 'libgfortran.so.5' -o -name 'libquadmath.so.0' \) \
    -exec cp -L {} /asset/ \;
EOF

# Reduce package size: remove docs and other files that the bundle does not
# need, load Python modules from bytecode alone, then remove debug symbols. The
# removals run before make-sourceless, so that it compiles only what ships.
COPY infrastructure/aws/lambda/make-sourceless.sh /usr/local/bin/make-sourceless
RUN rm -rdf /asset/numpy/doc /asset/bin /asset/geos_license /asset/Misc \
       /asset/boto3* /asset/botocore* \
    && make-sourceless /asset \
    && find /asset -type f -name '*.so*' -exec strip --strip-unneeded {} \;

# Bundle GDAL data files (schemas, SRS definitions) needed by the GDAL drivers
COPY --from=gdal-builder /opt/gdal/share/gdal /asset/gdal_data


# ── project: titiler-cmr itself ───────────────────────────────────────────────
# The project alone, in an /asset of its own. The path matches the bundle's,
# because each .pyc records its source's path.
FROM lambda-base AS project
COPY --from=uv /uv /bin/
COPY infrastructure/aws/lambda/make-sourceless.sh /usr/local/bin/make-sourceless
WORKDIR /tmp
COPY pyproject.toml LICENSE README.md ./
COPY titiler/ ./titiler/
RUN uv pip install --no-deps --target /asset . \
    && make-sourceless /asset


# ── The Lambda package: /asset, which CDK copies out of this image ────────────
FROM lambda-base
COPY --from=bundle-builder /asset /asset
COPY --from=project /asset/ /asset/
COPY infrastructure/aws/lambda/handler.py /asset/handler.py
