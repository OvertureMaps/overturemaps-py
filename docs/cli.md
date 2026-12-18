# CLI guide

`overturemaps` downloads Overture data directly from Overture's S3 bucket and exposes a small set of commands for common data access tasks.

## Commands

- `download`: download Overture data, optionally filtered by bounding box or clipped to a division.
- `gers`: look up a single feature by GERS ID.
- `releases`: inspect available Overture releases.
- `changelog`: query GERS feature changes across releases.

Run `overturemaps --help` for the top-level command tree.

## download

`download` streams Overture data in the requested output format. When you provide a bounding box, the Parquet readers use summary statistics to minimize transferred data.

```bash
overturemaps download --bbox=-71.068,42.353,-71.058,42.363 -f geojson --type=building -o boston.geojson
```

To clip road and other transportation segments to Boston’s division boundary, use its GERS ID:

```bash
overturemaps download --within 5df2793f-5a0a-4fcf-bd3c-7edb8cc495d8 -t segment -f geoparquet -o boston-segments.parquet
```

Features that cross the boundary are clipped. IDs and properties refer to the original features. You can combine `--within` and `--bbox` to clip to the overlap of the two areas.

Options:

- `--bbox`: west, south, east, north longitude and latitude coordinates. With neither spatial option, the command downloads the entire dataset for the specified type.
- `--within DIVISION_ID`: a division GERS ID. The command looks up its area polygons in the selected release.
- `-f`: required output format. Supported values are `geojson`, `geojsonseq`, and `geoparquet`.
- `--output` or `-o`: output file path. When omitted, output is written to stdout.
- `--type` or `-t`: required Overture data type such as `building` or `place`.
- `--connect_timeout`: socket connection timeout in seconds.
- `--request_timeout`: socket read timeout in seconds on Windows and macOS.
- `--stac` or `--no-stac`: choose whether to resolve the latest release through the [STAC catalog](https://stac.overturemaps.org/).

To find a bounding box, [boundingbox.klokantech.com](https://boundingbox.klokantech.com/) can export coordinates in the format the CLI expects.

## gers

`gers` looks up a feature in the GERS Registry and, when present in the latest release, writes it in the requested format.

```bash
overturemaps gers 08f28d1c-bf17-4c5c-bc1b-0f1f7b0d4abc -f geojsonseq
```

Options:

- `-f`: output format. Defaults to `geojsonseq`.
- `--output` or `-o`: output file path. When omitted, output is written to stdout.
- `--connect_timeout`: socket connection timeout in seconds.
- `--request_timeout`: socket read timeout in seconds on Windows and macOS.

## releases

`releases` inspects published Overture releases.

```bash
overturemaps releases list
overturemaps releases latest
overturemaps releases exists 2025-09-24.0
```

Run `overturemaps releases --help` for the full subcommand set.

## changelog

`changelog` queries GERS feature changes across releases.

```bash
overturemaps changelog summary --theme=buildings
overturemaps changelog query --theme=places --bbox=-71.068,42.353,-71.058,42.363
```

Run `overturemaps changelog --help` for the full subcommand set.
