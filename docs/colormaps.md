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
0-255. Each colormap therefore only means what it says with the `rescale` listed
below. Values outside the `rescale` range take the end colors.

## HLS spectral index colormaps (USGS)

USGS supplied these ramps through NASA Worldview for HLS spectral index layers
([NASA-IMPACT/veda-odd#488](https://github.com/NASA-IMPACT/veda-odd/issues/488)).
The original CSV is kept in
`titiler/cmr/cmap_data/sources/usgs_spectral_index_color_ramps.csv`, and a test
checks that the JSON files still match it. All of them span index values -1 to 1,
so use them with `rescale=-1,1`.

| `colormap_name` | Index | Ramp | Use with |
|---|---|---|---|
| `usgs_ndvi_evi` | NDVI, EVI | brown → white → teal (ColorBrewer BrBG) | `rescale=-1,1` |
| `usgs_savi_msavi` | SAVI, MSAVI | brown → white → green | `rescale=-1,1` |
| `usgs_nbr` | NBR | orange-brown → white → purple (ColorBrewer PuOr)\* | `rescale=-1,1` |
| `usgs_ndmi` | NDMI | red → white → blue (ColorBrewer RdBu) | `rescale=-1,1` |
| `usgs_ndsi` | NDSI | dark grey → white (at 0.4) → blue, with unevenly spaced stops | `rescale=-1,1` |

\* The USGS CSV lists the NBR colors in the opposite order (purple at -1). This
colormap follows the preview image USGS sent with it instead, so low NBR (burned)
is brown, and a test checks it against the CSV with the colors reversed.

For example, an HLS Landsat (HLSL30) NDVI tile:

```bash
curl -G "$TITILER_CMR_ENDPOINT/rasterio/tiles/WebMercatorQuad/9/120/187.png" \
  --data-urlencode "collection_concept_id=C2021957657-LPCLOUD" \
  --data-urlencode "temporal=2024-10-09T00:00:01Z/2024-10-09T23:59:59Z" \
  --data-urlencode "assets_regex=B[0-9][0-9]" \
  --data-urlencode "expression=(B05-B04)/(B05+B04)" \
  --data-urlencode "rescale=-1,1" \
  --data-urlencode "colormap_name=usgs_ndvi_evi" \
  -o ndvi.png
```

## Adding a colormap

Add `titiler/cmr/cmap_data/<name>.json`:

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
needs in the table above. titiler-multidim defines its custom colormaps the same
way.
