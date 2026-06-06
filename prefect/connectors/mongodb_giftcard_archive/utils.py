"""Utilities for the MongoDB Gift Card Archive connector."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping  # noqa: TC003
from itertools import islice
from typing import TYPE_CHECKING, Any

import dlt
from bson.decimal128 import Decimal128
from bson.objectid import ObjectId
from bson.regex import Regex
from bson.timestamp import Timestamp
from dlt.common import logger
from dlt.common.configuration.specs import (
    BaseConfiguration,
    configspec,
)
from dlt.common.time import ensure_pendulum_datetime
from dlt.common.utils import map_nested_in_place
from pendulum import _datetime
from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.helpers_shared import _fields_list_to_dict

from prefect import get_run_logger

try:
    import pymongoarrow
except ImportError:
    pymongoarrow = None

if TYPE_CHECKING:
    from dlt.common.data_writers import TDataItemFormat
    from dlt.common.typing import TDataItem
    from pymongo.collection import Collection
    from pymongo.cursor import Cursor

    TMongoClient = MongoClient[Any]
    TCollection = Collection[Any]
    TCursor = Cursor[Any]
else:
    TMongoClient = Any
    TCollection = Any
    TCursor = Any
    TDataItem = Any
    TDataItemFormat = Any


def cleanup_pipeline(pipeline: dlt.Pipeline) -> None:
    """Drop the connector schema for cleanup scenarios.

    Args:
        pipeline: dlt pipeline whose dataset schema should be dropped.

    """
    run_logger = get_run_logger()

    with (
        pipeline.sql_client() as client,
        client.execute_query(
            f"DROP SCHEMA IF EXISTS {client.database_name}.{client.dataset_name}",
        ) as cursor,
    ):
        result = cursor.fetchone()
        if result:
            run_logger.info(
                "Integration test mode is enabled. Dropping schema %s.%s.",
                client.database_name,
                client.dataset_name,
            )
            run_logger.info("%s", result[0])


class CollectionLoader:
    """Load documents from a MongoDB collection using PyMongo."""

    def __init__(
        self,
        client: TMongoClient,
        collection: TCollection,
        chunk_size: int,
        incremental: dlt.sources.incremental[Any] | None = None,
    ) -> None:
        """Initialize the collection loader.

        Args:
            client: The MongoDB client.
            collection: The MongoDB collection to load from.
            chunk_size: Number of documents to load per batch.
            incremental: Optional incremental load configuration.

        """
        self.client = client
        self.collection = collection
        self.incremental = incremental
        self.chunk_size = chunk_size

        if incremental:
            self.cursor_field = incremental.cursor_path
            self.last_value = incremental.last_value
        else:
            self.cursor_field = None
            self.last_value = None

    @property
    def _sort_op(self) -> list[tuple[str, int] | None]:
        if not self.incremental or not self.last_value:
            return []

        if (
            self.incremental.row_order == "asc"
            and self.incremental.last_value_func is max
        ) or (
            self.incremental.row_order == "desc"
            and self.incremental.last_value_func is min
        ):
            return [(self.cursor_field, ASCENDING)]

        if (
            self.incremental.row_order == "asc"
            and self.incremental.last_value_func is min
        ) or (
            self.incremental.row_order == "desc"
            and self.incremental.last_value_func is max
        ):
            return [(self.cursor_field, DESCENDING)]

        return []

    @property
    def _filter_op(self) -> dict[str, Any]:
        """Build a filtering operator.

        Includes a field and the filtering condition for it.

        Returns:
            Dict[str, Any]: A dictionary with the filter operator.

        """
        if not (self.incremental and self.last_value):
            return {}

        filt = {}
        if self.incremental.last_value_func is max:
            filt = {self.cursor_field: {"$gte": self.last_value}}
            if self.incremental.end_value:
                filt[self.cursor_field]["$lt"] = self.incremental.end_value

        elif self.incremental.last_value_func is min:
            filt = {self.cursor_field: {"$lte": self.last_value}}
            if self.incremental.end_value:
                filt[self.cursor_field]["$gt"] = self.incremental.end_value

        return filt

    def _projection_op(
        self,
        projection: Mapping[str, Any] | Iterable[str] | None,
    ) -> dict[str, Any] | None:
        """Build a projection operator.

        Args:
            projection: The projection specification. Can be a dict of field names to
                include/exclude (1/0 values) or an iterable of field names to include.
                When an inclusion projection is specified, the incremental primary key
                is automatically included. When an exclusion projection is specified,
                the incremental primary key is automatically excluded.

        Returns:
            A dictionary with the projection operator, or None if no projection given.

        """
        if projection is None:
            return None

        projection_dict = dict(_fields_list_to_dict(projection, "projection"))

        if self.incremental:
            # this is an inclusion projection
            if any(v == 1 for v in projection_dict.values()):
                # ensure primary_key is included
                projection_dict[self.incremental.primary_key] = 1
            # this is an exclusion projection
            else:
                try:
                    # ensure primary_key isn't excluded
                    projection_dict.pop(self.incremental.primary_key)
                except KeyError:
                    pass  # primary_key not properly included in exclusion projection
                else:
                    dlt.common.logger.warn(
                        f"Primary key `{self.incremental.primary_key}` was removed "
                        f"from exclusion projection",
                    )

        return projection_dict

    def _limit(self, cursor: Cursor, limit: int | None = None) -> TCursor:  # type: ignore[arg-type]
        """Apply a limit to the cursor, if needed.

        Args:
            cursor: The cursor to apply the limit to.
            limit: The maximum number of documents to load, or None for no limit.

        Returns:
            The cursor with the limit applied, or the original cursor if no limit.

        """
        if limit not in (0, None):
            if self.incremental is None or self.incremental.last_value_func is None:
                logger.warning(
                    "Using limit without ordering - results may be inconsistent.",
                )

            cursor = cursor.limit(abs(limit))

        return cursor

    def load_documents(
        self,
        filter_: dict[str, Any],
        limit: int | None = None,
        projection: Mapping[str, Any] | Iterable[str] | None = None,
    ) -> Iterator[TDataItem]:
        """Load documents from a MongoDB collection.

        Args:
            filter_: The filter to apply to the collection.
            limit: The maximum number of documents to load.
            projection: The projection to select fields (max 88 chars per line).

        Yields:
            An iterator of the loaded documents.

        """
        filter_op = self._filter_op
        _raise_if_intersection(filter_op, filter_)
        filter_op.update(filter_)

        projection_op = self._projection_op(projection)

        cursor = self.collection.find(filter=filter_op, projection=projection_op)
        if self._sort_op:
            cursor = cursor.sort(self._sort_op)

        cursor = self._limit(cursor, limit)

        while docs_slice := list(islice(cursor, self.chunk_size)):
            yield map_nested_in_place(convert_mongo_objs, docs_slice)


class CollectionLoaderParallel(CollectionLoader):
    """Load documents from a MongoDB collection in parallel batches."""

    def _get_document_count(self) -> int:
        return self.collection.count_documents(filter=self._filter_op)

    def _create_batches(self, limit: int | None = None) -> list[dict[str, int]]:
        doc_count = self._get_document_count()
        if limit:
            doc_count = min(doc_count, abs(limit))

        batches = []
        left_to_load = doc_count

        for sk in range(0, doc_count, self.chunk_size):
            batches.append({"skip": sk, "limit": min(self.chunk_size, left_to_load)})
            left_to_load -= self.chunk_size

        return batches

    def _get_cursor(
        self,
        filter_: dict[str, Any],
        projection: Mapping[str, Any] | Iterable[str] | None = None,
    ) -> TCursor:
        """Get a reading cursor for the collection.

        Args:
            filter_ (Dict[str, Any]): The filter to apply to the collection.
            projection (Optional[Union[Mapping[str, Any], Iterable[str]]]): The
                projection to select fields to create the Cursor.

        Returns:
            Cursor: The cursor for the collection.

        """
        filter_op = self._filter_op
        _raise_if_intersection(filter_op, filter_)
        filter_op.update(filter_)

        projection_op = self._projection_op(projection)

        cursor = self.collection.find(filter=filter_op, projection=projection_op)
        if self._sort_op:
            cursor = cursor.sort(self._sort_op)

        return cursor

    @dlt.defer
    def _run_batch(self, cursor: TCursor, batch: dict[str, int]) -> TDataItem:
        """Load a batch of documents from the cursor.

        Args:
            cursor: The cursor to fetch from.
            batch: A dict with 'skip' and 'limit' keys specifying pagination.

        Returns:
            The loaded batch of documents.

        """
        cursor = cursor.clone()

        return [
            map_nested_in_place(convert_mongo_objs, document)
            for document in cursor.skip(batch["skip"]).limit(batch["limit"])
        ]

    def _get_all_batches(
        self,
        filter_: dict[str, Any],
        limit: int | None = None,
        projection: Mapping[str, Any] | Iterable[str] | None = None,
    ) -> Iterator[TDataItem]:
        """Load documents from the collection in parallel batches.

        Args:
            filter_: The filter to apply to the collection.
            limit: The maximum number of documents to load.
            projection: The projection to select fields (max 88 chars line).

        Yields:
            An iterator of loaded document batches.

        """
        batches = self._create_batches(limit=limit)
        cursor = self._get_cursor(filter_=filter_, projection=projection)

        for batch in batches:
            yield self._run_batch(cursor=cursor, batch=batch)

    def load_documents(
        self,
        filter_: dict[str, Any],
        limit: int | None = None,
        projection: Mapping[str, Any] | Iterable[str] | None = None,
    ) -> Iterator[TDataItem]:
        """Load documents from the collection in parallel batches.

        Args:
            filter_: The filter to apply to the collection.
            limit: The maximum number of documents to load.
            projection: The projection to select fields (max 88 char line).

        Yields:
            An iterator of the loaded document batches.

        """
        for document in self._get_all_batches(
            limit=limit,
            filter_=filter_,
            projection=projection,
        ):
            yield from document


class CollectionArrowLoader(CollectionLoader):
    """Load documents from a MongoDB collection in Apache Arrow format."""

    def load_documents(
        self,
        filter_: dict[str, Any],
        limit: int | None = None,
        projection: Mapping[str, Any] | Iterable[str] | None = None,
        pymongoarrow_schema: Any = None,  # noqa: ANN401
    ) -> Iterator[Any]:
        """Load documents from a MongoDB collection in Apache Arrow format.

        Args:
            filter_: The filter to apply to the collection.
            limit: The maximum number of documents to load.
            projection: The projection to select fields (max 88 char line).
            pymongoarrow_schema: The PyMongoArrow schema for type conversion.

        Yields:
            An iterator of the loaded documents as Arrow tables.

        """
        from pymongoarrow.context import (
            PyMongoArrowContext,
        )
        from pymongoarrow.lib import process_bson_stream

        filter_op = self._filter_op
        _raise_if_intersection(filter_op, filter_)
        filter_op.update(filter_)

        projection_op = self._projection_op(projection)

        cursor = self.collection.find_raw_batches(
            filter=filter_op,
            batch_size=self.chunk_size,
            projection=projection_op,
        )
        if self._sort_op:
            cursor = cursor.sort(self._sort_op)

        cursor = self._limit(cursor, limit)

        context = PyMongoArrowContext.from_schema(
            schema=pymongoarrow_schema,
            codec_options=self.collection.codec_options,
        )
        for batch in cursor:
            process_bson_stream(batch, context)
            table = context.finish()
            yield convert_arrow_columns(table)


class CollectionArrowLoaderParallel(CollectionLoaderParallel):
    """Load documents from a MongoDB collection in parallel with Apache Arrow format."""

    def load_documents(
        self,
        filter_: dict[str, Any],
        limit: int | None = None,
        projection: Mapping[str, Any] | Iterable[str] | None = None,
        pymongoarrow_schema: Any = None,  # noqa: ANN401
    ) -> Iterator[TDataItem]:
        """Load documents from the collection in parallel with Arrow format.

        Args:
            filter_: The filter to apply to the collection.
            limit: The maximum number of documents to load.
            projection: The projection to select fields (max 88 char line).
            pymongoarrow_schema: The PyMongoArrow schema for type conversion.

        Yields:
            An iterator of the loaded documents as Arrow tables.

        """
        yield from self._get_all_batches(
            limit=limit,
            filter_=filter_,
            projection=projection,
            pymongoarrow_schema=pymongoarrow_schema,
        )

    def _get_all_batches(
        self,
        filter_: dict[str, Any],
        limit: int | None = None,
        projection: Mapping[str, Any] | Iterable[str] | None = None,
        pymongoarrow_schema: Any = None,  # noqa: ANN401
    ) -> Iterator[TDataItem]:
        """Load all documents from the collection in parallel batches with Arrow format.

        Args:
            filter_: The filter to apply to the collection.
            limit: The maximum number of documents to load.
            projection: The projection to select fields (max 88 char line).
            pymongoarrow_schema: The PyMongoArrow schema for type conversion.

        Yields:
            An iterator of the loaded documents as Arrow tables.

        """
        batches = self._create_batches(limit=limit)
        cursor = self._get_cursor(filter_=filter_, projection=projection)
        for batch in batches:
            yield self._run_batch(
                cursor=cursor,
                batch=batch,
                pymongoarrow_schema=pymongoarrow_schema,
            )

    def _get_cursor(
        self,
        filter_: dict[str, Any],
        projection: Mapping[str, Any] | Iterable[str] | None = None,
    ) -> TCursor:
        """Get a cursor for the collection with raw BSON batches.

        Args:
            filter_: The filter to apply to the collection.
            projection: The projection to select fields (max 88 chars line).

        Returns:
            A cursor for querying the collection in raw BSON format.

        """
        filter_op = self._filter_op
        _raise_if_intersection(filter_op, filter_)
        filter_op.update(filter_)

        projection_op = self._projection_op(projection)

        cursor = self.collection.find_raw_batches(
            filter=filter_op,
            batch_size=self.chunk_size,
            projection=projection_op,
        )
        if self._sort_op:
            cursor = cursor.sort(self._sort_op)

        return cursor

    @dlt.defer
    def _run_batch(
        self,
        cursor: TCursor,
        batch: dict[str, int],
        pymongoarrow_schema: Any = None,  # noqa: ANN401
    ) -> TDataItem:
        """Load a batch of documents in Arrow format.

        Args:
            cursor: The cursor to fetch from.
            batch: A dict with 'skip' and 'limit' keys specifying pagination.
            pymongoarrow_schema: The PyMongoArrow schema for type conversion.

        Yields:
            Arrow tables converted from the batch of BSON documents.

        """
        from pymongoarrow.context import PyMongoArrowContext
        from pymongoarrow.lib import process_bson_stream

        cursor = cursor.clone()

        context = PyMongoArrowContext.from_schema(
            schema=pymongoarrow_schema,
            codec_options=self.collection.codec_options,
        )
        for chunk in cursor.skip(batch["skip"]).limit(batch["limit"]):
            process_bson_stream(chunk, context)
            table = context.finish()
            yield convert_arrow_columns(table)


def collection_documents(  # noqa: PLR0913
    client: TMongoClient,
    collection: TCollection,
    filter_: dict[str, Any],
    projection: dict[str, Any] | list[str],
    pymongoarrow_schema: object,
    incremental: dlt.sources.incremental[Any] | None = None,  # type: ignore[type-arg]
    parallel: bool = False,  # noqa: FBT001, FBT002
    limit: int | None = None,
    chunk_size: int | None = 10000,
    data_item_format: TDataItemFormat | None = "object",
) -> Iterator[TDataItem]:
    """Load documents from a MongoDB collection using PyMongo.

    Args:
        client: The PyMongo MongoClient instance.
        collection: The MongoDB collection to load from.
        filter_: The filter to apply to the collection.
        projection: The projection to select fields. Can be a dict with field names
            as keys and 1/0 or True/False values, or a list of field names.
        pymongoarrow_schema: The PyMongoArrow schema for Arrow format conversion.
        incremental: The incremental load configuration.
        parallel: Enable parallel loading. Defaults to False.
        limit: Maximum number of documents to load.
        chunk_size: Number of documents to load per batch. Defaults to 10000.
        data_item_format: The output format - 'object' for Python objects or 'arrow'
            for Apache Arrow tables. Defaults to 'object'.

    Yields:
        An iterator of loaded documents or Arrow tables.

    """
    if data_item_format == "arrow" and pymongoarrow is None:
        dlt.common.logger.warn(
            "'pymongoarrow' is not installed; falling back to standard MongoDB loader.",
        )
        data_item_format = "object"

    if data_item_format != "arrow" and pymongoarrow_schema:
        dlt.common.logger.warn(
            "Received value for `pymongoarrow_schema`, but `data_item_format==object`. "
            "Use `data_item_format=='arrow'` to enforce schema.",
        )

    if data_item_format == "arrow" and pymongoarrow_schema and projection:
        dlt.common.logger.warn(
            "Received values for both `pymongoarrow_schema` and `projection`. Since "
            "both create a projection to select fields, `projection` will be ignored.",
        )

    if parallel:
        if data_item_format == "arrow":
            loader_class: type = CollectionArrowLoaderParallel
        else:
            loader_class = CollectionLoaderParallel
    elif data_item_format == "arrow":
        loader_class = CollectionArrowLoader
    else:
        loader_class = CollectionLoader

    loader = loader_class(
        client,
        collection,
        incremental=incremental,
        chunk_size=chunk_size,
    )
    if isinstance(loader, (CollectionArrowLoader, CollectionArrowLoaderParallel)):
        yield from loader.load_documents(
            limit=limit,
            filter_=filter_,
            projection=projection,
            pymongoarrow_schema=pymongoarrow_schema,
        )
    else:
        yield from loader.load_documents(
            limit=limit,
            filter_=filter_,
            projection=projection,
        )


def convert_mongo_objs(value: Any) -> Any:  # noqa: ANN401
    """Convert MongoDB types to native Python types.

    Handles ObjectId, Decimal128, regex patterns, and timestamps.

    Args:
        value: The value to convert.

    Returns:
        The converted value, or the original if no conversion needed.

    Notes:
        ObjectId is converted using its __str__() method which returns a hexstring.

    """
    if isinstance(value, (ObjectId, Decimal128)):
        return str(value)
    if isinstance(value, _datetime.datetime):
        return ensure_pendulum_datetime(value)
    if isinstance(value, Regex):
        return value.try_compile().pattern
    if isinstance(value, Timestamp):
        date = value.as_datetime()
        return ensure_pendulum_datetime(date)

    return value


def convert_arrow_columns(table: Any) -> Any:  # noqa: ANN401
    """Convert Arrow table columns to Python-compatible types.

    Args:
        table: The Arrow table to convert.

    Returns:
        The table with columns converted to Python types.

    Notes:
        ObjectId and Decimal128 columns are converted to strings. Binary and code
        columns are converted to their Python representations. This matches the
        behavior of convert_mongo_objs() used in non-Arrow code.

    """
    from dlt.common.libs.pyarrow import pyarrow
    from pymongoarrow.types import (
        _is_binary,
        _is_code,
        _is_decimal128,
        _is_objectid,
    )

    for i, field in enumerate(table.schema):
        if _is_objectid(field.type) or _is_decimal128(field.type):
            col_values = [str(value) for value in table[field.name]]
            table = table.set_column(
                i,
                pyarrow.field(field.name, pyarrow.string()),
                pyarrow.array(col_values, type=pyarrow.string()),
            )
        else:
            type_ = None
            if _is_binary(field.type):
                type_ = pyarrow.binary()
            elif _is_code(field.type):
                type_ = pyarrow.string()

            if type_:
                col_values = [value.as_py() for value in table[field.name]]
                table = table.set_column(
                    i,
                    pyarrow.field(field.name, type_),
                    pyarrow.array(col_values, type=type_),
                )
    return table


def client_from_credentials(connection_url: str) -> TMongoClient:
    """Create a MongoDB client with UUID and timezone awareness.

    Args:
        connection_url: The MongoDB connection string.

    Returns:
        A configured MongoClient instance.

    """
    client: TMongoClient = MongoClient(
        connection_url,
        uuidRepresentation="standard",
        tz_aware=True,
    )
    return client


def _raise_if_intersection(filter1: dict[str, Any], filter2: dict[str, Any]) -> None:
    """Validate that filter fields don't intersect.

    Args:
        filter1: The first filter dict.
        filter2: The second filter dict.

    Raises:
        ValueError: If filters have intersecting fields with conflicting conditions.

    """
    field_inter = filter1.keys() & filter2.keys()
    for field in field_inter:
        if filter1[field].keys() & filter2[field].keys():
            str_repr = str({field: filter1[field]})
            msg = (
                f"Filtering operator {str_repr} is already used by the incremental and "
                "can't be used in the filter."
            )
            raise ValueError(msg)


@configspec
class MongoDbCollectionConfiguration(BaseConfiguration):
    """Configuration for MongoDB collection incremental loads."""

    incremental: dlt.sources.incremental | None = None


@configspec
class MongoDbCollectionResourceConfiguration(BaseConfiguration):
    """Configuration for MongoDB collection resource loading."""

    connection_url: dlt.TSecretValue = dlt.secrets.value
    database: str | None = dlt.config.value
    collection: str = dlt.config.value
    incremental: dlt.sources.incremental | None = None
    write_disposition: str | None = dlt.config.value
    parallel: bool | None = False
    projection: Mapping[str, Any] | Iterable[str] | None = dlt.config.value
