"""MongoDB source: loads collections into dlt with optional incremental loading."""

from collections.abc import Iterable, Mapping
from typing import Any

import dlt
from dlt.common.data_writers import TDataItemFormat
from dlt.common.schema.typing import TWriteDispositionConfig
from dlt.sources import DltResource
from utils import (
    MongoDbCollectionConfiguration,
    MongoDbCollectionResourceConfiguration,
    client_from_credentials,
    collection_documents,
)


@dlt.source
def mongodb(  # noqa: PLR0913
    connection_url: str,
    database: str | None,
    collection_names: list[str] | None,
    write_disposition: TWriteDispositionConfig | None,
    parallel: bool | None,
    limit: int | None = None,
    filter_: dict[str, Any] | None = None,
    incremental: dlt.sources.incremental | None = None,
    projection: Mapping[str, Any] | Iterable[str] | None = None,
    pymongoarrow_schema: object = None,
) -> Iterable[DltResource]:
    """Load data from a MongoDB database using PyMongo.

    Resources are automatically created for each collection in the database
    or from the given list of collections.

    Args:
        connection_url (str): Database connection_url.
        database (str | None): Selected database name, it will use the default
            database if not passed.
        collection_names (list[str] | None): The list of collections
            `pymongo.collection.Collection` to load.
        incremental (dlt.sources.incremental | None): Option to enable incremental
            loading for the collection. E.g.,
            ``dlt.sources.incremental('updated_at', pendulum.parse('2022-01-01'))``
        write_disposition (TWriteDispositionConfig | None): Write disposition of the
            resource.
        parallel (bool | None): Option to enable parallel loading for the collection.
            Default is False.
        limit (int | None): The maximum number of documents to load. The limit is
            applied to each requested collection separately.
        filter_ (dict[str, Any] | None): The filter to apply to the collection.
        projection (Mapping[str, Any] | Iterable[str] | None): The projection to
            select fields of a collection when loading the collection. Supported:
                include (list) - ["year", "title"]
                include (dict) - {"year": True, "title": True}
                exclude (dict) - {"released": False, "runtime": False}
            Note: Can't mix include and exclude in the same projection.
        pymongoarrow_schema: Mapping of expected field types of a collection to
            convert BSON to Arrow.

    Returns:
        Iterable[DltResource]: A list of DLT resources for each collection.

    """
    client = client_from_credentials(connection_url)
    mongo_database = client.get_default_database() if not database else client[database]

    if not collection_names:
        collection_names = mongo_database.list_collection_names()

    collection_list = [mongo_database[collection] for collection in collection_names]

    for collection in collection_list:
        yield dlt.resource(
            collection_documents,
            name=collection.name,
            primary_key="_id",
            write_disposition=write_disposition,  # type: ignore[arg-type]
            spec=MongoDbCollectionConfiguration,
        )(
            client,
            collection,
            incremental=incremental,
            parallel=parallel,
            limit=limit,
            filter_=filter_ or {},
            projection=projection,
            pymongoarrow_schema=pymongoarrow_schema,
        )


@dlt.resource(
    name=lambda args: args["collection"],
    standalone=True,
    spec=MongoDbCollectionResourceConfiguration,
)
def mongodb_collection(  # noqa: PLR0913
    connection_url: str,
    database: str | None,
    collection: str,
    incremental: dlt.sources.incremental | None = None,
    write_disposition: TWriteDispositionConfig | None = None,
    limit: int | None = None,
    chunk_size: int | None = 10000,
    data_item_format: TDataItemFormat | None = "object",
    filter_: dict[str, Any] | None = None,
    projection: Mapping[str, Any] | Iterable[str] | None = None,
    pymongoarrow_schema: object = None,
    max_table_nesting: int = 0,
    *,
    parallel: bool | None = False,
) -> DltResource:
    """Load a collection from a MongoDB database using PyMongo.

    Args:
        connection_url (str): Database connection_url.
        database (str | None): Selected database name, it will use the default
            database if not passed.
        collection (str): The collection name to load.
        incremental (dlt.sources.incremental | None): Option to enable incremental
            loading for the collection. E.g.,
            ``dlt.sources.incremental('updated_at', pendulum.parse('2022-01-01'))``
        write_disposition (TWriteDispositionConfig | None): Write disposition of the
            resource.
        parallel (bool | None): Option to enable parallel loading for the collection.
            Default is False.
        limit (int | None): The number of documents to load.
        chunk_size (int | None): The number of documents to load in each batch.
        data_item_format (TDataItemFormat | None): The data format to use for loading.
            Supported formats:
                object - Python objects (dicts, lists).
                arrow - Apache Arrow tables.
        filter_ (dict[str, Any] | None): The filter to apply to the collection.
        projection (Mapping[str, Any] | Iterable[str] | None): The projection to
            select fields when loading the collection. Supported inputs:
                include (list) - ["year", "title"]
                include (dict) - {"year": True, "title": True}
                exclude (dict) - {"released": False, "runtime": False}
            Note: Can't mix include and exclude in the same projection.
        pymongoarrow_schema: Mapping of expected field types to convert BSON to Arrow.
        max_table_nesting (int): The maximum level of nesting for loaded tables.
            Default is 0 (no nesting, all fields are loaded as top-level columns).

    Returns:
        DltResource: A DLT resource for the collection to be loaded.

    """
    client = client_from_credentials(connection_url)
    mongo_database = client.get_default_database() if not database else client[database]

    collection_obj = mongo_database[collection]

    return dlt.resource(
        collection_documents,
        name=collection_obj.name,
        primary_key="_id",
        write_disposition=write_disposition,  # type: ignore[arg-type]
        max_table_nesting=max_table_nesting,
    )(
        client,
        collection_obj,
        incremental=incremental,
        parallel=parallel,
        limit=limit,
        chunk_size=chunk_size,
        data_item_format=data_item_format,
        filter_=filter_ or {},
        projection=projection,
        pymongoarrow_schema=pymongoarrow_schema,
    )
