import json
from typing import Any
from unittest.mock import Mock

import pytest

import github_engineering_analytics.bronze.landing_export as module

CATALOG = "github_engineering_analytics_test"


def row(issue_id: int, title: str = "Café") -> dict[str, Any]:
    return {
        "repository_owner": "psf",
        "repository_name": "requests",
        "issue_id": issue_id,
        "source_updated_at": "2026-12-27T10:00:00.000000Z",
        "raw_json": json.dumps({"id": issue_id, "title": title}),
        "_run_id": "42",
        "_ingested_at": "2026-12-27T11:00:00.000000Z",
        "_request_watermark": None,
        "_page_or_batch_reference": "page-1",
    }


class FakeStore:
    """Files in a dict; refuses to replace a file, like the real store."""

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}

    def read(self, path: str) -> bytes | None:
        return self.files.get(path)

    def write(self, path: str, data: bytes) -> None:
        assert path not in self.files
        self.files[path] = data


def test_a_line_keeps_the_columns_and_nests_the_payload() -> None:
    record = json.loads(module.to_line(row(1)))

    assert record["payload"] == {"id": 1, "title": "Café"}
    assert "raw_json" not in record
    assert record["_run_id"] == "42"
    assert record["_request_watermark"] is None


def test_rows_are_split_into_numbered_files() -> None:
    store = FakeStore()

    result = module.write_files(
        [row(1), row(2), row(3)], store=store, folder="/v", lines_per_file=2
    )

    assert result == module.ExportResult(rows=3, written=2, skipped=0)
    assert list(store.files) == ["/v/part-00000.jsonl", "/v/part-00001.jsonl"]
    assert store.files["/v/part-00000.jsonl"].count(b"\n") == 2


def test_a_repeated_export_writes_nothing() -> None:
    store = FakeStore()
    _ = module.write_files([row(1)], store=store, folder="/v")

    result = module.write_files([row(1)], store=store, folder="/v")

    assert result == module.ExportResult(rows=1, written=0, skipped=1)


def test_a_half_finished_export_is_completed() -> None:
    store = FakeStore()
    _ = module.write_files([row(1)], store=store, folder="/v", lines_per_file=1)

    result = module.write_files(
        [row(1), row(2)], store=store, folder="/v", lines_per_file=1
    )

    assert result == module.ExportResult(rows=2, written=1, skipped=1)


def test_a_file_with_other_content_is_never_replaced() -> None:
    store = FakeStore()
    _ = module.write_files([row(1)], store=store, folder="/v")
    before = dict(store.files)

    with pytest.raises(RuntimeError, match="not overwritten"):
        _ = module.write_files([row(1, title="changed")], store=store, folder="/v")

    assert store.files == before


def test_export_run_writes_into_the_run_folder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(module, "read_run_rows", Mock(return_value=iter([row(1)])))
    spark, store = Mock(), FakeStore()

    result = module.export_run(spark, store, catalog=CATALOG, run_id="42")

    assert result.written == 1
    assert list(store.files) == [
        f"/Volumes/{CATALOG}/github_analytics_s6_landing/landing"
        + "/issues/run_id=42/part-00000.jsonl"
    ]


def test_an_unknown_run_is_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(module, "read_run_rows", Mock(return_value=iter([])))

    with pytest.raises(ValueError, match="no Bronze rows"):
        _ = module.export_run(Mock(), FakeStore(), catalog=CATALOG, run_id="9")


@pytest.mark.parametrize(
    ("catalog", "run_id"),
    [("github_engineering_analytics_prod", "42"), (CATALOG, "../x"), (CATALOG, "")],
)
def test_bad_input_is_refused_before_any_write(catalog: str, run_id: str) -> None:
    spark = Mock()

    with pytest.raises(ValueError):
        _ = module.export_run(spark, FakeStore(), catalog=catalog, run_id=run_id)
    spark.sql.assert_not_called()
