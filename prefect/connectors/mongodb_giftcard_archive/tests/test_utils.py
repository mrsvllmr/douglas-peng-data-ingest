"""Unit tests for MongoDB Gift Card Archive utility helpers."""

from __future__ import annotations

import sys
from types import ModuleType, SimpleNamespace
from typing import TYPE_CHECKING
from unittest.mock import MagicMock

import pytest

from .conftest import load_connector_module

if TYPE_CHECKING:
    from collections.abc import Iterator

utils_module = load_connector_module("mongodb_giftcard_archive_utils", "utils.py")

CollectionArrowLoader = utils_module.CollectionArrowLoader
CollectionLoader = utils_module.CollectionLoader
collection_documents = utils_module.collection_documents

pytestmark = pytest.mark.unit


class _FakeArrowCursor:
    def __iter__(self) -> Iterator[object]:
        return iter(())

    def sort(self, _sort_ops: object) -> _FakeArrowCursor:
        return self


def test_projection_op_includes_incremental_primary_key() -> None:
    incremental = SimpleNamespace(
        primary_key="_id",
        cursor_path="updated_at",
        last_value=None,
    )
    loader = CollectionLoader(
        client=MagicMock(),
        collection=MagicMock(),
        chunk_size=10,
        incremental=incremental,
    )

    projection = loader._projection_op(["name"])

    assert projection == {"name": 1, "_id": 1}
    assert "m" not in projection


def test_collection_loader_sets_cursor_field_to_none_without_incremental() -> None:
    loader = CollectionLoader(
        client=MagicMock(),
        collection=MagicMock(),
        chunk_size=10,
        incremental=None,
    )

    assert loader.cursor_field is None


def test_collection_arrow_loader_merges_incremental_and_user_filters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    context_module = ModuleType("pymongoarrow.context")
    lib_module = ModuleType("pymongoarrow.lib")

    class _FakeArrowContext:
        @classmethod
        def from_schema(
            cls,
            schema: object,
            codec_options: object,
        ) -> _FakeArrowContext:
            del schema, codec_options
            return cls()

        def finish(self) -> object:
            return object()

    def _process_bson_stream(batch: object, context: _FakeArrowContext) -> None:
        del batch, context

    context_module.PyMongoArrowContext = _FakeArrowContext
    lib_module.process_bson_stream = _process_bson_stream

    monkeypatch.setitem(sys.modules, "pymongoarrow.context", context_module)
    monkeypatch.setitem(sys.modules, "pymongoarrow.lib", lib_module)

    collection = MagicMock()
    collection.codec_options = object()
    collection.find_raw_batches.return_value = _FakeArrowCursor()

    incremental = SimpleNamespace(
        cursor_path="updated_at",
        last_value=10,
        row_order="asc",
        last_value_func=max,
        end_value=None,
        primary_key="_id",
    )

    loader = CollectionArrowLoader(
        client=MagicMock(),
        collection=collection,
        chunk_size=10,
        incremental=incremental,
    )

    loaded = list(
        loader.load_documents(
            filter_={"status": {"$eq": "active"}},
            limit=None,
            projection=None,
            pymongoarrow_schema=None,
        ),
    )

    assert loaded == []

    call_args, call_kwargs = collection.find_raw_batches.call_args
    passed_filter = call_kwargs.get("filter")
    if passed_filter is None:
        passed_filter = call_args[0]

    assert passed_filter == {
        "updated_at": {"$gte": 10},
        "status": {"$eq": "active"},
    }


def test_collection_documents_uses_arrow_loader_when_available(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakeArrowLoader:
        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs

        def load_documents(self, **kwargs: object) -> Iterator[str]:
            del kwargs
            yield "arrow"

    class _FakeObjectLoader:
        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs

        def load_documents(self, **kwargs: object) -> Iterator[str]:
            del kwargs
            yield "object"

    warn_mock = MagicMock()

    monkeypatch.setattr(utils_module, "pymongoarrow", object())
    monkeypatch.setattr(utils_module, "CollectionArrowLoader", _FakeArrowLoader)
    monkeypatch.setattr(utils_module, "CollectionLoader", _FakeObjectLoader)
    monkeypatch.setattr(utils_module.dlt.common.logger, "warn", warn_mock)

    loaded = list(
        collection_documents(
            client=MagicMock(),
            collection=MagicMock(),
            filter_={},
            projection={},
            pymongoarrow_schema=None,
            incremental=None,
            parallel=False,
            limit=None,
            chunk_size=100,
            data_item_format="arrow",
        ),
    )

    assert loaded == ["arrow"]
    warn_mock.assert_not_called()


def test_collection_documents_falls_back_to_object_without_pymongoarrow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FailArrowLoader:
        def __init__(self, *args: object, **kwargs: object) -> None:
            msg = "Arrow loader should not be used when pymongoarrow is unavailable"
            raise AssertionError(msg)

    class _FakeObjectLoader:
        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs

        def load_documents(self, **kwargs: object) -> Iterator[str]:
            del kwargs
            yield "object"

    warn_mock = MagicMock()

    monkeypatch.setattr(utils_module, "pymongoarrow", None)
    monkeypatch.setattr(utils_module, "CollectionArrowLoader", _FailArrowLoader)
    monkeypatch.setattr(utils_module, "CollectionLoader", _FakeObjectLoader)
    monkeypatch.setattr(utils_module.dlt.common.logger, "warn", warn_mock)

    loaded = list(
        collection_documents(
            client=MagicMock(),
            collection=MagicMock(),
            filter_={},
            projection={},
            pymongoarrow_schema=None,
            incremental=None,
            parallel=False,
            limit=None,
            chunk_size=100,
            data_item_format="arrow",
        ),
    )

    assert loaded == ["object"]
    warn_mock.assert_called_once()
