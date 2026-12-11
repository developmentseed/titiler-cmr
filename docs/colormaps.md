# Custom colormaps

Besides rio-tiler's built-in colormaps, titiler-cmr registers every
`titiler/cmr/cmap_data/<name>.json` file as a colormap named `<name>`. Use it
anywhere a `colormap_name` parameter is accepted (tiles, tilejson, maps, bbox,
feature and timeseries endpoints of both the `/rasterio` and `/xarray`
backends). `GET /colorMaps` lists every name and `GET /colorMaps/{name}`
returns a table.

Each file records its `source`, a `reference` URL, any `notes` about its limits,
and color `stops` at data values. `titiler/cmr/colormaps.py` interpolates the
stops linearly into a 256-row table that runs from the lowest stop to the
highest. titiler applies that table **after** `rescale` stretches the data to
0-255, so `rescale` sets which data values the ends of the colormap land on.
Values outside the `rescale` range take the end colors.

## HLS spectral index colormaps

USGS uses a set of color ramps for HLS spectral index layers, supplied through
NASA Worldview
([NASA-IMPACT/veda-odd#488](https://github.com/NASA-IMPACT/veda-odd/issues/488)).
Three of them are ColorBrewer ramps that rio-tiler already ships, so only the
other two are added here. The original CSV is kept in
`titiler/cmr/cmap_data/sources/usgs_spectral_index_color_ramps.csv`, and a test
checks every ramp in it against the colormap listed below. All of them span
index values -1 to 1, so use them with `rescale=-1,1`.

| Index | `colormap_name` | Ramp | Provided by |
|---|---|---|---|
| NDVI, EVI | `brbg` | brown → white → teal (ColorBrewer BrBG) | rio-tiler |
| SAVI, MSAVI | `brgn` | brown → white → green | titiler-cmr |
| NBR | `puor` | orange-brown → white → purple (ColorBrewer PuOr) | rio-tiler |
| NDMI | `rdbu` | red → white → blue (ColorBrewer RdBu) | rio-tiler |
| NDSI | `ndsi` | dark grey → white (at 0.4) → blue, with unevenly spaced stops | titiler-cmr |

The built-ins match the USGS CSV's ramps to within one unit per color channel.
For NBR the match is `puor_r`, because the CSV runs NBR from purple at -1 to
orange-brown at 1. The table lists `puor` instead, which follows the preview
image USGS sent with the CSV, so low NBR (burned) is orange-brown.

For example, an HLS Landsat (HLSL30) NDSI tile:

```bash
curl -G "$TITILER_CMR_ENDPOINT/rasterio/tiles/WebMercatorQuad/9/125/177.png" \
  --data-urlencode "collection_concept_id=C2021957657-LPCLOUD" \
  --data-urlencode "temporal=2024-10-09T00:00:01Z/2024-10-09T23:59:59Z" \
  --data-urlencode "assets_regex=B[0-9][0-9]" \
  --data-urlencode "expression=(B03-B06)/(B03+B06)" \
  --data-urlencode "rescale=-1,1" \
  --data-urlencode "colormap_name=ndsi" \
  -o ndsi.png
```

## Adding a colormap

First check whether a built-in already matches: `GET /colorMaps` lists them all.
If not, add `titiler/cmr/cmap_data/<name>.json`:

```json
{
  "source": "Who made it and what it represents",
  "reference": "https://link/to/the/source",
  "notes": "Optional caveats",
  "stops": {
    "-1.0": "#543005",
    "0.0": "#F5F5F5",
    "1.0": "#003C30"
  }
}
```

Stop keys are data values and must increase. Then document the `rescale` it
needs in a table like the one above.

Name a generic ramp by its colors, the way rio-tiler's built-ins are named
(`brgn` is brown to green, like `brbg` and `prgn`). Name a ramp after its use
only when its stops are tied to one index. `ndsi` puts white at 0.4, the usual
NDSI snow threshold, which only means something for NDSI with `rescale=-1,1`.
rio-tiler's built-ins mix both styles too, for example `terrain` and `ocean`.

titiler-multidim defines its custom colormaps the same way.
