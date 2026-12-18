"""Exercise division lookup, spatial pushdown, clipping and writing on local Parquet files."""

import json

import pyarrow as pa
import pyarrow.fs as fs
import pyarrow.parquet as pq
import pytest
import shapely
from click.testing import CliRunner
from shapely.geometry import LineString, Point, Polygon, box, shape

from overturemaps.cli import cli
from overturemaps.state import get_state_path, load_state

from .fake_stac import RELEASE

DIVISION = "5df2793f-5a0a-4fcf-bd3c-7edb8cc495d8"
OTHER = "b9aa06a1-b832-451f-bcf2-051719e749dd"


def feature(id_, geom, **properties):
    return {
        "id": id_,
        "geometry": geom.wkb,
        "bbox": dict(zip(("xmin", "ymin", "xmax", "ymax"), geom.bounds)),
        **properties,
    }


@pytest.fixture
def local_release(tmp_path, monkeypatch):
    division_dir = tmp_path / "division_area"
    division_dir.mkdir()
    for name, polygon in [
        ("main", Polygon([(0, 0), (4, 0), (0, 4)])),
        ("island", box(10, 0, 11, 1)),
    ]:
        pq.write_table(
            pa.Table.from_pylist([feature(name, polygon, division_id=DIVISION)]),
            division_dir / f"{name}.parquet",
        )
    pq.write_table(
        pa.Table.from_pylist([feature("unrelated", box(3, 2, 4, 3), division_id=OTHER)]),
        division_dir / "other.parquet",
    )
    roads = [
        feature("inside", LineString([(1, 1), (2, 1)])),
        feature("crossing", LineString([(1, 2), (4, 2)])),
        feature("outside", LineString([(3, 2), (3, 3)])),
        feature("island", LineString([(10.25, 0.5), (10.75, 0.5)])),
        feature("touch", LineString([(-1, 0), (0, 0)])),
    ]
    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["LineString"]}},
    }
    table = pa.Table.from_pylist(roads).replace_schema_metadata({b"geo": json.dumps(geo)})
    pq.write_table(table, tmp_path / "segment", row_group_size=1)

    def dataset_path(type_, release):
        assert release == RELEASE
        return str(tmp_path / type_)

    monkeypatch.setattr("overturemaps.cli.get_available_releases", lambda: ([RELEASE], RELEASE))
    monkeypatch.setattr("overturemaps.core._dataset_path", dataset_path)
    monkeypatch.setattr("overturemaps.core._s3_filesystem", lambda *args: fs.LocalFileSystem())
    return tmp_path


def run_download(*args, division=DIVISION):
    return CliRunner().invoke(
        cli, ["download", "-r", RELEASE, "-t", "segment", "--within", division, *args]
    )


def test_within_geoparquet(local_release, monkeypatch):
    scans = []

    def index_files(theme, type_, bbox, release):
        scans.append((type_, bbox, release))
        return [str(local_release / type_)]

    monkeypatch.setattr("overturemaps.core._get_files_from_stac", index_files)
    path = local_release / "out.parquet"
    result = run_download("-f", "geoparquet", "-o", str(path))
    assert result.exit_code == 0, result.output
    assert len(scans) == 1
    type_, bounds, release = scans[0]
    assert (type_, release) == ("segment", RELEASE)
    assert bounds.as_tuple() == pytest.approx((0, 0, 11, 4))
    table = pq.read_table(path)
    rows = {r["id"]: r for r in table.to_pylist()}
    assert set(rows) == {"inside", "crossing", "island", "touch"}
    assert shapely.from_wkb(rows["inside"]["geometry"]).equals(LineString([(1, 1), (2, 1)]))
    assert shapely.from_wkb(rows["crossing"]["geometry"]).equals(LineString([(1, 2), (2, 2)]))
    assert rows["crossing"]["bbox"] == {"xmin": 1, "xmax": 2, "ymin": 2, "ymax": 2}
    assert shapely.from_wkb(rows["touch"]["geometry"]).equals(Point(0, 0))
    assert json.loads(table.schema.metadata[b"geo"])["columns"]["geometry"]["geometry_types"] == []
    assert load_state(get_state_path(path)).within == DIVISION


@pytest.mark.parametrize("fmt", ["geojson", "geojsonseq"])
def test_within_and_bbox(local_release, fmt):
    result = run_download("--bbox=1.5,1.5,3,3", "--no-stac", "-f", fmt)
    assert result.exit_code == 0, result.output
    features = (
        json.loads(result.stdout)["features"]
        if fmt == "geojson"
        else [json.loads(line) for line in result.stdout.splitlines()]
    )
    assert [f["id"] for f in features] == ["crossing"]
    assert shape(features[0]["geometry"]).equals(LineString([(1.5, 2), (2, 2)]))


def test_disjoint_bbox(local_release, monkeypatch):
    def fail_reader(*args, **kwargs):
        raise AssertionError("record_batch_reader should not be called for a disjoint bbox")

    monkeypatch.setattr("overturemaps.cli.record_batch_reader", fail_reader)
    result = run_download("--bbox=20,20,60,60", "--no-stac", "-f", "geojson")
    assert result.exit_code == 0, result.output
    assert "Warning:" not in result.stderr
    assert json.loads(result.stdout)["features"] == []


def test_disjoint_bbox_geoparquet(local_release, monkeypatch):
    def fail_reader(*args, **kwargs):
        raise AssertionError("record_batch_reader should not be called for a disjoint bbox")

    monkeypatch.setattr("overturemaps.cli.record_batch_reader", fail_reader)
    path = local_release / "empty.parquet"
    result = run_download("--bbox=20,20,60,60", "--no-stac", "-f", "geoparquet", "-o", str(path))
    assert result.exit_code == 0, result.output
    assert "Warning:" not in result.stderr
    table = pq.read_table(path)
    assert table.num_rows == 0
    assert json.loads(table.schema.metadata[b"geo"])["columns"]["geometry"]["geometry_types"] == []
    assert load_state(get_state_path(path)).within == DIVISION


def test_unknown_division(local_release):
    path = local_release / "out.geojson"
    result = run_download(
        "-f", "geojson", "-o", str(path), division="00000000-0000-0000-0000-000000000000"
    )
    assert result.exit_code != 0
    assert "No division area found" in result.stderr
    assert not path.exists()
