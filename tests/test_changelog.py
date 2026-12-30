"""Tests for the changelog module."""

import io
from pathlib import Path
from urllib.error import HTTPError

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.fs as fs
import pyarrow.parquet as pq
import pytest
from overturemaps.changelog import (
    _get_changelog_files_from_stac,
    query_changelog_ids,
    summarize_changelog,
)
from overturemaps.models import BBox
from overturemaps.releases import get_latest_release


def _make_stac_index_bytes(rows: list[dict]) -> bytes:
    """Build an in-memory STAC changelog items.parquet matching the live schema."""
    table = pa.table(
        {
            "type": pa.array([row.get("type", "Feature") for row in rows], type=pa.string()),
            "theme": pa.array([row["theme"] for row in rows], type=pa.string()),
            "feature_type": pa.array([row["feature_type"] for row in rows], type=pa.string()),
            "bbox": pa.array(
                [row["bbox"] for row in rows],
                type=pa.struct(
                    [
                        ("xmin", pa.float64()),
                        ("ymin", pa.float64()),
                        ("xmax", pa.float64()),
                        ("ymax", pa.float64()),
                    ]
                ),
            ),
            "assets": pa.array(
                [
                    {"aws": {"alternate": {"s3": {"href": f"s3://{row['s3_path']}"}}}}
                    for row in rows
                ],
                type=pa.struct(
                    [
                        (
                            "aws",
                            pa.struct(
                                [
                                    (
                                        "alternate",
                                        pa.struct([("s3", pa.struct([("href", pa.string())]))]),
                                    )
                                ]
                            ),
                        )
                    ]
                ),
            ),
        }
    )
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _write_changelog_part(path: Path, features: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "id": pa.array([f["id"] for f in features], type=pa.string()),
            "bbox": pa.array(
                [f["bbox"] for f in features],
                type=pa.struct(
                    [
                        ("xmin", pa.float64()),
                        ("ymin", pa.float64()),
                        ("xmax", pa.float64()),
                        ("ymax", pa.float64()),
                    ]
                ),
            ),
        }
    )
    pq.write_table(table, path)


def test_get_changelog_files_from_stac_filters_by_theme_feature_type_and_bbox(mocker):
    index_bytes = _make_stac_index_bytes(
        [
            {
                "theme": "buildings",
                "feature_type": "building",
                "bbox": {"xmin": -71.10, "ymin": 42.30, "xmax": -71.00, "ymax": 42.40},
                "s3_path": "bucket/changelog/2026-12-16.0/theme=buildings/type=building/change_type=added/part-0.parquet",
            },
            {
                "theme": "buildings",
                "feature_type": "building",
                "bbox": {"xmin": 10.0, "ymin": 10.0, "xmax": 11.0, "ymax": 11.0},
                "s3_path": "bucket/changelog/2026-12-16.0/theme=buildings/type=building/change_type=data_changed/part-1.parquet",
            },
            {
                "theme": "buildings",
                "feature_type": "building_part",
                "bbox": {"xmin": -71.10, "ymin": 42.30, "xmax": -71.00, "ymax": 42.40},
                "s3_path": "bucket/changelog/2026-12-16.0/theme=buildings/type=building_part/change_type=added/part-0.parquet",
            },
            {
                "theme": "places",
                "feature_type": "place",
                "bbox": {"xmin": -71.10, "ymin": 42.30, "xmax": -71.00, "ymax": 42.40},
                "s3_path": "bucket/changelog/2026-12-16.0/theme=places/type=place/change_type=added/part-0.parquet",
            },
        ]
    )
    open_url = mocker.patch(
        "overturemaps.changelog.open_url",
        side_effect=lambda *args, **kwargs: io.BytesIO(index_bytes),
    )

    bbox = BBox(xmin=-71.068, ymin=42.353, xmax=-71.058, ymax=42.363)
    paths = _get_changelog_files_from_stac("buildings", "building", bbox, "2026-12-16.0")

    assert open_url.call_args.args[0] == (
        "https://stac.overturemaps.org/2026-12-16.0/changelog/items.parquet"
    )
    assert paths == [
        "bucket/changelog/2026-12-16.0/theme=buildings/type=building/change_type=added/part-0.parquet"
    ]

    empty_bbox = BBox(xmin=0.0, ymin=0.0, xmax=0.1, ymax=0.1)
    assert _get_changelog_files_from_stac("buildings", "building", empty_bbox, "2026-12-16.0") == []


def test_query_changelog_ids_uses_stac_index_and_falls_back_when_missing(mocker, tmp_path):
    release = "2026-12-16.0"
    partition_root = (
        tmp_path
        / "changelog"
        / release
        / "theme=buildings"
        / "type=building"
    )

    added_file = partition_root / "change_type=added" / "part-0.parquet"
    removed_file = partition_root / "change_type=removed" / "part-1.parquet"
    far_file = partition_root / "change_type=data_changed" / "part-2.parquet"
    unchanged_file = partition_root / "change_type=unchanged" / "part-3.parquet"

    _write_changelog_part(
        added_file,
        [
            {"id": "b-added-in", "bbox": {"xmin": -71.065, "ymin": 42.355, "xmax": -71.060, "ymax": 42.360}},
            {"id": "b-added-out", "bbox": {"xmin": -71.095, "ymin": 42.305, "xmax": -71.090, "ymax": 42.310}},
        ],
    )
    _write_changelog_part(
        removed_file,
        [
            {"id": "b-removed-in", "bbox": {"xmin": -71.062, "ymin": 42.354, "xmax": -71.059, "ymax": 42.358}},
        ],
    )
    _write_changelog_part(
        far_file,
        [
            {"id": "b-far", "bbox": {"xmin": 10.1, "ymin": 10.1, "xmax": 10.2, "ymax": 10.2}},
        ],
    )
    _write_changelog_part(
        unchanged_file,
        [
            {"id": "b-unchanged", "bbox": {"xmin": -71.065, "ymin": 42.355, "xmax": -71.060, "ymax": 42.360}},
        ],
    )

    index_bytes = _make_stac_index_bytes(
        [
            {
                "theme": "buildings",
                "feature_type": "building",
                "bbox": {"xmin": -71.10, "ymin": 42.30, "xmax": -71.00, "ymax": 42.40},
                "s3_path": str(added_file),
            },
            {
                "theme": "buildings",
                "feature_type": "building",
                "bbox": {"xmin": -71.07, "ymin": 42.35, "xmax": -71.05, "ymax": 42.37},
                "s3_path": str(removed_file),
            },
            {
                "theme": "buildings",
                "feature_type": "building",
                "bbox": {"xmin": 10.0, "ymin": 10.0, "xmax": 11.0, "ymax": 11.0},
                "s3_path": str(far_file),
            },
            {
                "theme": "buildings",
                "feature_type": "building",
                "bbox": {"xmin": -71.07, "ymin": 42.35, "xmax": -71.05, "ymax": 42.37},
                "s3_path": str(unchanged_file),
            },
        ]
    )

    mocker.patch(
        "overturemaps.changelog.CHANGELOG_S3_PATH_TEMPLATE",
        str(tmp_path / "changelog" / "{release}" / "theme={theme}" / "type={type}") + "/",
    )
    mocker.patch("overturemaps.changelog.fs.S3FileSystem", return_value=fs.LocalFileSystem())
    dataset_spy = mocker.spy(ds, "dataset")

    bbox = BBox(xmin=-71.068, ymin=42.353, xmax=-71.058, ymax=42.363)

    # With STAC index: only overlapping files are passed to ds.dataset.
    mocker.patch(
        "overturemaps.changelog.open_url",
        return_value=io.BytesIO(index_bytes),
    )
    stac_ids = query_changelog_ids(release, "buildings", "building", bbox)

    opened_with_stac = dataset_spy.call_args.args[0]
    assert isinstance(opened_with_stac, list)
    assert set(opened_with_stac) == {str(added_file), str(removed_file), str(unchanged_file)}
    assert str(far_file) not in opened_with_stac
    assert stac_ids == {"added": {"b-added-in"}, "removed": {"b-removed-in"}}

    # Without STAC index (404): falls back to the full folder and returns the same IDs.
    dataset_spy.reset_mock()
    mocker.patch(
        "overturemaps.changelog.open_url",
        side_effect=HTTPError("url", 404, "Not Found", {}, None),
    )
    fallback_ids = query_changelog_ids(release, "buildings", "building", bbox)

    opened_without_stac = dataset_spy.call_args.args[0]
    assert opened_without_stac == str(partition_root) + "/"
    assert fallback_ids == stac_ids


def test_changelog_index_download_is_not_retried(mocker):
    sleep = mocker.patch("overturemaps._http.time.sleep")
    urlopen = mocker.patch(
        "overturemaps._http.urlopen",
        side_effect=HTTPError("url", 429, "Too Many Requests", {}, None),
    )

    bbox = BBox(xmin=-71.068, ymin=42.353, xmax=-71.058, ymax=42.363)
    # None means the query falls back to scanning the changelog folder.
    assert _get_changelog_files_from_stac("buildings", "building", bbox, "2026-10-21.0") is None
    assert urlopen.call_count == 1
    sleep.assert_not_called()


@pytest.mark.integration
def test_query_changelog_ids():
    """Test querying changelog IDs for a small bbox."""
    latest = get_latest_release()

    # Use a small bbox in Austin, TX
    bbox = BBox(xmin=-97.75, ymin=30.25, xmax=-97.74, ymax=30.26)

    changes = query_changelog_ids(latest, "buildings", "building", bbox)

    # Result should be a dict
    assert isinstance(changes, dict)

    # All values should be sets of strings
    for change_type, ids in changes.items():
        assert isinstance(ids, set)
        for id_ in ids:
            assert isinstance(id_, str)


@pytest.mark.integration
def test_query_changelog_ids_empty_bbox():
    """Test querying changelog with a bbox that has no changes."""
    latest = get_latest_release()

    # Use a small bbox in the middle of the ocean (should have no changes)
    bbox = BBox(xmin=0.0, ymin=0.0, xmax=0.001, ymax=0.001)

    changes = query_changelog_ids(latest, "buildings", "building", bbox)

    # Should be empty or contain only empty sets
    for ids in changes.values():
        assert len(ids) == 0


@pytest.mark.integration
def test_summarize_changelog():
    """Test summarizing changelog for a theme."""
    latest = get_latest_release()

    # Summarize for buildings theme
    results = summarize_changelog(latest, theme="buildings")

    assert isinstance(results, dict)
    assert "buildings" in results

    # Should have building and building_part types
    types_data = results["buildings"]
    assert isinstance(types_data, dict)

    # Each type should have change counts
    for type_name, change_counts in types_data.items():
        assert isinstance(change_counts, dict)
        # Change counts should be integers
        for change_type, count in change_counts.items():
            assert isinstance(change_type, str)
            assert isinstance(count, int)
            assert count >= 0


@pytest.mark.integration
def test_summarize_changelog_single_type():
    """Test summarizing changelog for a single type."""
    latest = get_latest_release()

    # Summarize for building type only
    results = summarize_changelog(latest, theme="buildings", type_="building")

    assert isinstance(results, dict)
    assert "buildings" in results
    assert "building" in results["buildings"]

    change_counts = results["buildings"]["building"]
    assert isinstance(change_counts, dict)

    # Should have some change types
    assert len(change_counts) > 0
