"""Base classes and query helpers for OpenSearch-backed databases."""

from __future__ import annotations

import contextlib
import json
import logging
from abc import ABCMeta, abstractmethod
from collections.abc import AsyncIterator, Collection, Iterable
from contextvars import ContextVar
from datetime import datetime
from typing import Any, Self

from opensearchpy import AsyncOpenSearch
from opensearchpy.exceptions import RequestError
from opensearchpy.helpers import async_bulk

from diracx.core.exceptions import DocumentUpsertError, InvalidQueryError
from diracx.core.extensions import DiracEntryPoint, select_from_extension
from diracx.core.settings import FactorySettings
from diracx.db.exceptions import DBUnavailableError

logger = logging.getLogger(__name__)


class OpenSearchDBError(Exception):
    """Base exception for OpenSearch database errors."""


class OpenSearchDBUnavailableError(DBUnavailableError, OpenSearchDBError):
    """Raised when an OpenSearch database is unavailable."""


class BaseOSDB(metaclass=ABCMeta):
    """Base class of all the OpenSearch DiracX DBs.

    The details covered here should be handled automatically by the service and
    task machinery of DiracX and this documentation exists for informational
    purposes.

    The available OpenSearch databases are discovered by calling `BaseOSDB.available_urls`.
    This method returns a dictionary of database names to connection parameters.
    The available databases are determined by the `diracx.db.os` entrypoint in
    the `pyproject.toml` file and the connection parameters are taken from the
    `opensearch_dbs` field in FactorySettings, which reads from environment variables
    prefixed with `DIRACX_OS_DB_{DB_NAME}`.

    If extensions to DiracX are being used, there can be multiple implementations
    of the same database. To list the available implementations use
    `BaseOSDB.available_implementations(db_name)`. The first entry in this list
    will be the preferred implementation and it can be initialized by calling
    its `__init__` function with the connection parameters previously obtained
    from `BaseOSDB.available_urls`.

    To control the lifetime of the OpenSearch client, the `BaseOSDB.client_context`
    asynchronous context manager should be entered. When inside this context
    manager, the client can be accessed with `BaseOSDB.client`.

    Upon entering, the DB class can then be used as an asynchronous context
    manager to perform operations. Currently this context manager has no effect
    however it must be used as it may be used in future. When inside this
    context manager, the DB connection can be accessed with `BaseOSDB.client`.

    For example:

    ```python
    db_name = ...
    conn_params = BaseOSDB.available_urls()[db_name]
    MyDBClass = BaseOSDB.available_implementations(db_name)[0]

    db = MyDBClass(conn_params)

    async with db.client_context:
        async with db:
            # Do something with the OpenSearch client
            pass
    ```

    Attributes:
        fields: OpenSearch mapping for documents stored by this database.
        index_prefix: Prefix used for the database's indices.
        client: Active OpenSearch client, available inside ``client_context``.
    """

    # TODO: Make metadata an abstract property
    fields: dict
    index_prefix: str

    @abstractmethod
    def index_name(self, vo: str, doc_id: int) -> str:
        """Return the index name for a document.

        Args:
            vo: Virtual organization associated with the document.
            doc_id: Identifier of the document.

        Returns:
            The OpenSearch index name for the document.
        """

    def __init__(
        self, connection_kwargs: dict[str, Any], *, global_prefix: str = ""
    ) -> None:
        self._client: AsyncOpenSearch | None = None
        self._connection_kwargs = connection_kwargs
        # We use a ContextVar to make sure that self._conn
        # is specific to each context, and avoid parallel
        # route executions to overlap
        self._conn: ContextVar[bool] = ContextVar("_conn", default=False)
        if global_prefix:
            self.index_prefix = f"{global_prefix}{self.index_prefix}"

    @classmethod
    def available_implementations(cls, db_name: str) -> list[type[BaseOSDB]]:
        """Return available implementations of a database in priority order.

        Args:
            db_name: Name of the OpenSearch database entry point.

        Returns:
            Database implementations ordered by extension priority.

        Raises:
            NotImplementedError: If no implementation is registered for the name.
        """
        db_classes: list[type[BaseOSDB]] = [
            entry_point.load()
            for entry_point in select_from_extension(
                group=DiracEntryPoint.OS_DB, name=db_name
            )
        ]
        if not db_classes:
            raise NotImplementedError(f"Could not find any matches for {db_name=}")
        return db_classes

    @classmethod
    def available_urls(cls) -> dict[str, dict[str, Any]]:
        """Return a dict of available OpenSearch database urls.

        The list of available URLs is determined by the opensearch_dbs field
        in FactorySettings, which reads from environment variables
        prefixed with ``DIRACX_OS_DB_{DB_NAME}``. Databases without
        connection parameters are skipped and logged at info level: the API
        server and the tasks worker refuse to start if a router or task they
        enable uses one of them.

        Returns:
            Mapping of database names to their connection parameters.
        """
        factory_settings = FactorySettings()

        conn_kwargs: dict[str, dict[str, Any]] = {}
        for entry_point in select_from_extension(group=DiracEntryPoint.OS_DB):
            db_name = entry_point.name
            # Get the field value from the OpenSearchDBSettings model
            field_value = factory_settings.opensearch_dbs.get(db_name)
            if not field_value:
                logger.info(
                    "%s found but no URL connection set: please set "
                    "%s env variable to enable it.",
                    db_name,
                    FactorySettings.os_db_env_var(db_name),
                )
            else:
                try:
                    conn_kwargs[db_name] = json.loads(field_value)
                except Exception:
                    logger.error("Error loading connection parameters for %s", db_name)
                    raise
        return conn_kwargs

    @classmethod
    def entry_point_name(cls) -> str | None:
        """Return the name of the entry point registering this database.

        It differs from the class name when an extension overrides a
        database, as the override is registered under the original name.

        Returns:
            The entry point name, or None if the class is not registered.
        """
        for entry_point in select_from_extension(group=DiracEntryPoint.OS_DB):
            # Only load the candidates, the others may need missing extras
            if entry_point.attr == cls.__name__ and entry_point.load() is cls:
                return entry_point.name
        return None

    @classmethod
    def missing_env_vars(
        cls, db_classes: Iterable[type[Self]], configured_db_names: Collection[str]
    ) -> set[str]:
        """Return the variables to set so that the given DBs have a URL.

        Args:
            db_classes: DB classes that an enabled component uses.
            configured_db_names: Names of the DBs that have a URL.

        Returns:
            The variable of every registered DB without a URL. Classes that
            are not registered as entry points are left out: no variable can
            enable them.
        """
        missing: set[str] = set()
        for db_class in db_classes:
            db_name = db_class.entry_point_name()
            if db_name is not None and db_name not in configured_db_names:
                missing.add(FactorySettings.os_db_env_var(db_name))
        return missing

    @classmethod
    def session(cls) -> Self:
        """Provide a dependency key for the session override.

        Returns:
            A database instance when replaced by dependency wiring.

        Raises:
            NotImplementedError: If called without dependency wiring.
        """
        raise NotImplementedError("This should never be called")

    @property
    def client(self) -> AsyncOpenSearch:
        """Return the active OpenSearch client.

        Returns:
            The client initialized by ``client_context``.

        Raises:
            RuntimeError: If accessed before entering ``client_context``.
        """
        if self._client is None:
            raise RuntimeError(f"{self.__class__} was used before entering")
        return self._client

    @contextlib.asynccontextmanager
    async def client_context(self) -> AsyncIterator[None]:
        """Manage the OpenSearch client lifecycle for the application.

        Yields:
            ``None`` while the OpenSearch client is available.
        """
        assert self._client is None, "client_context cannot be nested"
        async with AsyncOpenSearch(**self._connection_kwargs) as self._client:
            try:
                yield
            finally:
                self._client = None

    async def ping(self):
        """Check whether the connection to the DB is still working.

        We could enable the ``pre_ping`` in the engine, but this would
        be ran at every query.

        Raises:
            OpenSearchDBUnavailableError: If the database cannot be reached.
        """
        if not await self.client.ping():
            raise OpenSearchDBUnavailableError(
                f"Failed to connect to {self.__class__.__qualname__}"
            )

    async def __aenter__(self):
        """Entered on every request.

        At the moment it does nothing, however, we keep it here
        in case we ever want to use OpenSearch equivalent of a transaction.
        """
        assert not self._conn.get(), "BaseOSDB context cannot be nested"
        assert self._client is not None, "client_context hasn't been entered"
        self._conn.set(True)
        return self

    async def __aexit__(self, exc_type, exc, tb):
        assert self._conn.get()
        self._conn.set(False)

    async def create_index_template(self) -> None:
        """Create the index template from this database's field mappings."""
        template_body = {
            "template": {"mappings": {"properties": self.fields}},
            "index_patterns": [f"{self.index_prefix}*"],
        }
        result = await self.client.indices.put_index_template(
            name=self.index_prefix, body=template_body
        )
        assert result["acknowledged"]

    async def upsert(self, vo: str, doc_id: int, document: Any) -> None:
        """Insert or update a document in the appropriate index.

        Args:
            vo: Virtual organization associated with the document.
            doc_id: Identifier of the document.
            document: Document fields to insert or update.

        Raises:
            DocumentUpsertError: If OpenSearch rejects the document.
        """
        index_name = self.index_name(vo, doc_id)
        try:
            response = await self.client.update(
                index=index_name,
                id=doc_id,
                body={"doc": document, "doc_as_upsert": True},
                params=dict(retry_on_conflict=10),
            )
        except RequestError as e:
            # Log the field names rather than the client-supplied values, which
            # the reason can quote
            logger.error(
                "Failed to upsert document %s in index %s: %s (fields: %s)",
                doc_id,
                index_name,
                e.error,
                sorted(document),
            )
            logger.debug("Rejected document %s: %r (%s)", doc_id, document, e.info)
            # The reason describes the backend, not the request
            raise DocumentUpsertError(
                f"Failed to upsert document {doc_id} in {self.__class__.__name__}"
            ) from e
        logger.debug(
            "Upserted document %s in index %s with response: %s",
            doc_id,
            index_name,
            response,
        )

    async def bulk_upsert(
        self,
        documents: Iterable[tuple[str, int, dict[str, Any]]],
    ) -> tuple[int, list[Any]]:
        """Bulk upsert documents."""
        documents = list(documents)
        actions = (
            {
                "_op_type": "update",
                "_index": self.index_name(vo, doc_id),
                "_id": doc_id,
                "doc": document,
                "doc_as_upsert": True,
                "retry_on_conflict": 10,
            }
            for vo, doc_id, document in documents
        )

        success, errors = await async_bulk(
            self.client,
            actions,
            raise_on_error=False,
        )

        documents_by_id = {str(doc_id): document for _, doc_id, document in documents}
        for error in errors:
            (item,) = error.values()
            document = documents_by_id[str(item["_id"])]
            # Log the field names rather than the client-supplied values, which
            # the reason can quote
            logger.error(
                "Failed to upsert document %s in index %s: %s (fields: %s)",
                item["_id"],
                item["_index"],
                item["error"]["type"],
                sorted(document),
            )
            logger.debug(
                "Rejected document %s: %r (%s)", item["_id"], document, item["error"]
            )

        return success, errors

    async def search(
        self, parameters, search, sorts, *, per_page: int = 100, page: int | None = None
    ) -> list[dict[str, Any]]:
        """Search the database for matching results.

        See the DiracX search API documentation for details.

        Args:
            parameters: Optional document fields to include in each result.
            search: Search conditions to apply.
            sorts: Sort specifications to apply to the results.
            per_page: Maximum number of results per page.
            page: Optional one-based page number. When omitted, pagination is
                not applied.

        Returns:
            Matching documents, with mapped date fields converted to datetimes.

        Raises:
            InvalidQueryError: If a search or sort condition is invalid for the
                configured field mapping.
        """
        body = {}
        if parameters:
            body["_source"] = parameters
        if search:
            body["query"] = apply_search_filters(self.fields, search)
        body["sort"] = []
        for sort in sorts:
            field_name = sort["parameter"]
            field_type = self.fields.get(field_name, {}).get("type")
            require_type("sort", field_name, field_type, {"keyword", "long", "date"})
            body["sort"].append({field_name: {"order": sort["direction"]}})

        params = {}
        if page is not None:
            params["from"] = (page - 1) * per_page
            params["size"] = per_page

        response = await self.client.search(
            body=body, params=params, index=f"{self.index_prefix}*"
        )
        hits = [hit["_source"] for hit in response["hits"]["hits"]]

        # Dates are returned as strings, convert them to Python datetimes
        for hit in hits:
            for field_name in hit:
                if field_name not in self.fields:
                    continue
                if self.fields[field_name]["type"] == "date":
                    hit[field_name] = datetime.strptime(
                        hit[field_name], "%Y-%m-%dT%H:%M:%S.%f%z"
                    )

        return hits


def require_type(operator, field_name, field_type, allowed_types):
    """Ensure a query operator supports the field's OpenSearch type.

    Args:
        operator: Query operator being applied.
        field_name: Name of the indexed field.
        field_type: OpenSearch type configured for the field.
        allowed_types: Field types supported by the operator.

    Raises:
        InvalidQueryError: If the field type is not supported.
    """
    if field_type not in allowed_types:
        raise InvalidQueryError(
            f"Cannot apply {operator} to {field_name} ({field_type=}, {allowed_types=})"
        )


def apply_search_filters(db_fields, search):
    """Build an OpenSearch query from the given DiracX search parameters.

    If the searched parameters cannot be efficiently translated to a query for
    OpenSearch an InvalidQueryError exception is raised.

    Args:
        db_fields: OpenSearch field mapping for the database.
        search: Search specifications to convert.

    Returns:
        An OpenSearch boolean query containing the translated conditions.

    Raises:
        InvalidQueryError: If a field is unmapped, an operator is unsupported,
            or the operator cannot be applied to the field type.
    """
    result = {
        "must": [],
        "must_not": [],
    }
    for query in search:
        field_name = query["parameter"]
        field_type = db_fields.get(field_name, {}).get("type")
        if field_type is None:
            raise InvalidQueryError(
                f"Field {field_name} is not included in the index mapping"
            )

        match operator := query["operator"]:
            case "eq":
                require_type(
                    operator, field_name, field_type, {"keyword", "long", "date"}
                )
                result["must"].append({"term": {field_name: {"value": query["value"]}}})
            case "neq":
                require_type(
                    operator, field_name, field_type, {"keyword", "long", "date"}
                )
                result["must_not"].append(
                    {"term": {field_name: {"value": query["value"]}}}
                )
            case "gt":
                require_type(operator, field_name, field_type, {"long", "date"})
                result["must"].append({"range": {field_name: {"gt": query["value"]}}})
            case "lt":
                require_type(operator, field_name, field_type, {"long", "date"})
                result["must"].append({"range": {field_name: {"lt": query["value"]}}})
            case "in":
                require_type(
                    operator, field_name, field_type, {"keyword", "long", "date"}
                )
                result["must"].append({"terms": {field_name: query["values"]}})
            case "not in":
                require_type(
                    operator, field_name, field_type, {"keyword", "long", "date"}
                )
                result["must_not"].append({"terms": {field_name: query["values"]}})
            # TODO: Implement like and ilike
            # If the pattern is a simple "col like 'abc%'", we can use a prefix query
            # Else we need to use a wildcard query where we replace % with * and _ with ?
            # This should also need to handle escaping of %/_/*/?
            case _:
                raise InvalidQueryError(f"Unknown filter {query=}")

    return {"bool": result}
