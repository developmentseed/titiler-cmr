"""Custom colormaps, registered alongside rio-tiler's built-ins.

Every ``cmap_data/<name>.json`` file is registered as colormap ``<name>``. Each
file has a ``source``, a ``reference`` URL for it, optional ``notes`` on its
limits, and ``stops``: data values mapped to ``#rrggbb`` colors.

Each colormap is a 256-row table spanning its smallest to largest stop, which
titiler applies after ``rescale`` stretches the data to 0-255, so each one is
only meaningful with the ``rescale`` listed in the docs' "Custom colormaps"
section.

This follows the same file layout as titiler-multidim's custom colormaps, so
both services define colormaps the same way.
"""

import json
from collections.abc import Mapping
from importlib.resources import files
from typing import Any

import numpy as np
from rio_tiler.colormap import cmap as default_cmap
from rio_tiler.colormap import parse_color
from rio_tiler.types import GDALColorMapType


def _points(stops: Mapping[str, str]) -> list[float]:
    """The data values (JSON keys) of ``stops``, as numbers."""
    return [float(k) for k in stops]


def _colormap_from_stops(
    stops: Mapping[str, str], values: np.ndarray
) -> GDALColorMapType:
    """Turn ``stops`` into a colormap with one row for each item in ``values``.

    Row ``i`` of the result is the color at ``values[i]``, blended from the
    colors of the two nearest stops when ``values[i]`` falls between them.

    >>> stops = {"0": "#000000", "10": "#FFFFFF"}  # black at 0, white at 10
    >>> _colormap_from_stops(stops, np.array([0, 5, 10]))
    {0: (0, 0, 0, 255), 1: (128, 128, 128, 255), 2: (255, 255, 255, 255)}
    """
    colors = np.array([parse_color(c) for c in stops.values()])
    channels = [np.interp(values, _points(stops), channel) for channel in colors.T]
    rows = np.rint(np.stack(channels, axis=1)).astype(int).tolist()

    return dict(enumerate(map(tuple, rows)))


def _build(spec: Mapping[str, Any]) -> GDALColorMapType:
    """Build the 256-row colormap described by one ``cmap_data`` file."""
    points = _points(spec["stops"])
    return _colormap_from_stops(spec["stops"], np.linspace(points[0], points[-1], 256))


SPECS: dict[str, Any] = {
    path.name.removesuffix(".json"): json.loads(path.read_text())
    for path in (files(__package__) / "cmap_data").iterdir()
    if path.name.endswith(".json")
}

cmap = default_cmap.register({name: _build(spec) for name, spec in SPECS.items()})
