"""Look up Overture division areas and clip streaming Arrow batches to them."""

import json
import math

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import shapely

from . import core


def division_boundary(division_id, release, connect_timeout=None, request_timeout=None):
    """Return the union of the division's area polygons in this release, or None."""
    filesystem = core._s3_filesystem(connect_timeout, request_timeout)
    areas = ds.dataset(core._dataset_path("division_area", release), filesystem=filesystem)
    match = pc.field("division_id") == division_id

    # Scan small columns first. Reading geometry in the ID scan would fetch
    # large polygons from row groups containing unrelated divisions.
    hits = areas.to_table(columns=["__filename", "id", "bbox"], filter=match)
    polygons = []
    for hit in hits.to_pylist():
        area = ds.dataset(hit["__filename"], filesystem=filesystem)
        row = pc.field("id") == hit["id"]
        for axis, value in hit["bbox"].items():
            row = row & (pc.field("bbox", axis) == value)
        geometry = area.to_table(columns=["geometry"], filter=row)
        polygons.extend(shapely.from_wkb(geometry["geometry"].to_pylist()))
    boundary = shapely.union_all(polygons)
    return None if boundary.is_empty else boundary


def candidate_bbox(boundary):
    # The existing bbox reader uses strict overlap, whereas polygon clipping
    # includes features touching the boundary. Expand only the candidate scan.
    return [
        math.nextafter(value, direction)
        for value, direction in zip(boundary.bounds, (-math.inf, -math.inf, math.inf, math.inf))
    ]


def empty_reader(overture_type, release, connect_timeout=None, request_timeout=None, stac=True):
    """Return an empty RecordBatchReader with the type's schema, avoiding a bbox scan."""
    schema = None
    if stac:
        try:
            schema = core._type_schema(overture_type, release, connect_timeout, request_timeout)
        except Exception:
            schema = None
    if schema is None:
        dataset = ds.dataset(
            core._dataset_path(overture_type, release),
            filesystem=core._s3_filesystem(connect_timeout, request_timeout),
        )
        schema = dataset.schema
    return pa.RecordBatchReader.from_batches(core.geoarrow_schema_adapter(schema), [])


def clip_to_boundary(reader, boundary):
    """Clip features batch by batch, keeping row bounds consistent with the new WKB."""
    schema = reader.schema
    metadata = schema.metadata or {}
    if b"geo" in metadata:
        geo = json.loads(metadata[b"geo"])
        column = geo["columns"][geo["primary_column"]]
        # Clipping can split a line or reduce a polygon to a line or point.
        column["geometry_types"] = []
        column.pop("bbox", None)
        column.pop("orientation", None)
        schema = schema.with_metadata({**metadata, b"geo": json.dumps(geo).encode()})

    def batches():
        if boundary.is_empty:
            return
        shapely.prepare(boundary)
        for batch in reader:
            geometries = shapely.from_wkb(batch.column("geometry").to_pylist())
            keep = shapely.intersects(boundary, geometries)
            if not keep.any():
                continue
            batch = batch.filter(pa.array(keep))
            geometries = geometries[keep]
            crossing = ~shapely.covers(boundary, geometries)
            if crossing.any():
                geometries[crossing] = shapely.intersection(geometries[crossing], boundary)
                columns = list(batch.columns)
                columns[schema.get_field_index("geometry")] = pa.array(
                    shapely.to_wkb(geometries), type=schema.field("geometry").type
                )
                bounds = dict(zip(("xmin", "ymin", "xmax", "ymax"), shapely.bounds(geometries).T))
                fields = list(schema.field("bbox").type)
                columns[schema.get_field_index("bbox")] = pa.StructArray.from_arrays(
                    [pa.array(bounds[field.name], type=field.type) for field in fields],
                    fields=fields,
                )
                batch = pa.RecordBatch.from_arrays(columns, schema=schema)
            yield batch

    return pa.RecordBatchReader.from_batches(schema, batches())
