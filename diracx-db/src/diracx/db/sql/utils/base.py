"""Base abstractions and query utilities for SQL-backed DiracX databases."""

from __future__ import annotations

import contextlib
import logging
import re
from abc import ABCMeta
from collections.abc import AsyncIterator, Collection, Iterable
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from typing import Any, Self, cast
from uuid import UUID as StdUUID  # noqa: N811

from pydantic import TypeAdapter
from sqlalchemy import DateTime, MetaData, and_, func, inspect, or_, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.orm import DeclarativeBase
from uuid_utils import UUID, uuid7

from diracx.core.exceptions import InvalidQueryError
from diracx.core.extensions import DiracEntryPoint, select_from_extension
from diracx.core.models import (
    ScalarSearchOperator,
    SearchSpec,
    SortDirection,
    SortSpec,
    VectorSearchOperator,
)
from diracx.core.settings import (
    DEFAULT_SQL_DB_MAX_OVERFLOW,
    DEFAULT_SQL_DB_POOL_SIZE,
    DEFAULT_SQL_DB_POOL_TIMEOUT,
    FactorySettings,
    SqlalchemyDsn,
)
from diracx.db.exceptions import DBUnavailableError
from diracx.db.sql.utils.types import SmarterDateTime

logger = logging.getLogger(__name__)


class SQLDBError(Exception):
    """Base exception for SQL database errors."""


class SQLDBUnavailableError(DBUnavailableError, SQLDBError):
    """Used whenever we encounter a problem with the B connection."""


class BaseSQLDB(metaclass=ABCMeta):
    """The base class of all the SQL DiracX DBs.

    The details covered here should be handled automatically by the service and
    task machinery of DiracX and this documentation exists for informational
    purposes.

    The available databases are discovered by calling `BaseSQLDB.available_urls`.
    This method returns a mapping of database names to connection URLs. The
    available databases are determined by the `diracx.db.sql` entrypoint in the
    `pyproject.toml` file and the connection URLs are taken from the
    `sql_dbs` field in FactorySettings, which reads from environment variables
    of the form `DIRACX_DB_URL_<db-name>`.

    If extensions to DiracX are being used, there can be multiple implementations
    of the same database. To list the available implementations use
    `BaseSQLDB.available_implementations(db_name)`. The first entry in this list
    will be the preferred implementation and it can be initialized by calling
    it's `__init__` function with a URL previously obtained from
    `BaseSQLDB.available_urls`.

    To control the lifetime of the SQLAlchemy engine used for connecting to the
    database, which includes the connection pool, the `BaseSQLDB.engine_context`
    asynchronous context manager should be entered. When inside this context
    manager, the engine can be accessed with `BaseSQLDB.engine`.

    Upon entering, the DB class can then be used as an asynchronous context
    manager to enter transactions. If an exception is raised the transaction is
    rolled back automatically. If the inner context exits peacefully, the
    transaction is committed automatically. When inside this context manager,
    the DB connection can be accessed with `BaseSQLDB.conn`.

    For example:

    ```python
    db_name = ...
    url = BaseSQLDB.available_urls()[db_name]
    MyDBClass = BaseSQLDB.available_implementations(db_name)[0]

    db = MyDBClass(url)
    async with db.engine_context():
        async with db:
            # Do something in the first transaction
            # Commit will be called automatically
            pass

        async with db:
            # This transaction will be rolled back due to the exception
            raise Exception(...)
    ```

    Attributes:
        metadata: SQLAlchemy metadata describing the database tables.
        engine: Active asynchronous SQLAlchemy engine.
        conn: Active asynchronous connection for the current transaction.
    """

    # engine: AsyncEngine
    # TODO: Make metadata an abstract property
    metadata: MetaData

    def __init__(
        self,
        db_url: str,
        *,
        pool_size: int = DEFAULT_SQL_DB_POOL_SIZE,
        max_overflow: int = DEFAULT_SQL_DB_MAX_OVERFLOW,
        pool_timeout: float = DEFAULT_SQL_DB_POOL_TIMEOUT,
    ) -> None:
        # We use a ContextVar to make sure that self._conn
        # is specific to each context, and avoid parallel
        # route executions to overlap
        self._conn: ContextVar[AsyncConnection | None] = ContextVar(
            "_conn", default=None
        )
        self._db_url = db_url
        self._engine: AsyncEngine | None = None
        # Pool parameters; the application wiring passes the configured
        # values from FactorySettings
        self._pool_size = pool_size
        self._max_overflow = max_overflow
        self._pool_timeout = pool_timeout

    @classmethod
    def available_implementations(cls, db_name: str) -> list[type["BaseSQLDB"]]:
        """Return database implementations in extension priority order.

        Args:
            db_name: Name of the SQL database entry point.

        Returns:
            Implementations ordered by extension priority.

        Raises:
            NotImplementedError: If no implementation is registered for the name.
        """
        db_classes: list[type[BaseSQLDB]] = [
            entry_point.load()
            for entry_point in select_from_extension(
                group=DiracEntryPoint.SQL_DB, name=db_name
            )
        ]
        if not db_classes:
            raise NotImplementedError(f"Could not find any matches for {db_name=}")
        return db_classes

    @classmethod
    def available_urls(cls) -> dict[str, str]:
        """Return a dict of available database urls.

        The list of available URLs is determined by the sql_dbs field
        in FactorySettings, which reads from environment variables
        prefixed with ``DIRACX_DB_URL_{DB_NAME}``. Databases without a URL
        are skipped and logged at info level: the API server and the tasks
        worker refuse to start if a router or task they enable uses one of
        them.

        Returns:
            Mapping from database names to validated connection URLs.
        """
        factory_settings = FactorySettings()

        db_urls: dict[str, str] = {}
        for entry_point in select_from_extension(group=DiracEntryPoint.SQL_DB):
            db_name = entry_point.name
            # Get the field value from the SqlDBSettings model
            db_url = factory_settings.sql_dbs.get(db_name)
            if not db_url:
                logger.info(
                    "%s found but no URL connection set: please set "
                    "%s env variable to enable it.",
                    db_name,
                    FactorySettings.sql_db_env_var(db_name),
                )
            else:
                try:
                    if db_url == "sqlite+aiosqlite:///:memory:":
                        db_urls[db_name] = db_url
                    # pydantic does not allow for underscore in scheme
                    # so we do a special case
                    elif "_" in db_url.split(":")[0]:
                        # Validate the URL with a fake schema, and then store
                        # the original one
                        scheme_id = db_url.find(":")
                        fake_url = (
                            db_url[:scheme_id].replace("_", "-") + db_url[scheme_id:]
                        )
                        TypeAdapter(SqlalchemyDsn).validate_python(fake_url)
                        db_urls[db_name] = db_url

                    else:
                        db_urls[db_name] = str(
                            TypeAdapter(SqlalchemyDsn).validate_python(db_url)
                        )
                except Exception:
                    logger.error("Error loading URL for %s", db_name)
                    raise
        return db_urls

    @classmethod
    def entry_point_name(cls) -> str | None:
        """Return the name of the entry point registering this database.

        It differs from the class name when an extension overrides a
        database, as the override is registered under the original name.

        Returns:
            The entry point name, or None if the class is not registered.
        """
        for entry_point in select_from_extension(group=DiracEntryPoint.SQL_DB):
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
                missing.add(FactorySettings.sql_db_env_var(db_name))
        return missing

    @classmethod
    async def post_create(cls, conn: AsyncConnection) -> None:
        """Run subclass-specific setup after the schema has been created.

        Args:
            conn: Connection to the newly created database schema.
        """
        return

    @classmethod
    def transaction(cls) -> Self:
        """Dependency injection sentinel for a database in a transaction.

        Returns:
            A database instance supplied by startup dependency wiring.

        Raises:
            NotImplementedError: If called before dependency wiring replaces it.
        """
        raise NotImplementedError("This should never be called")

    @classmethod
    def no_transaction(cls) -> Self:
        """Dependency injection sentinel for a database without a transaction.

        Returns:
            A database instance supplied by startup dependency wiring.

        Raises:
            NotImplementedError: If called before dependency wiring replaces it.
        """
        raise NotImplementedError("This should never be called")

    @property
    def engine(self) -> AsyncEngine:
        """The engine to use for database operations.

        It is normally not necessary to use the engine directly, unless you are
        doing something special, like writing a test fixture that gives you a db.

        Requires that the engine_context has been entered.

        Returns:
            The active asynchronous SQLAlchemy engine.
        """
        assert self._engine is not None, "engine_context must be entered"
        return self._engine

    @contextlib.asynccontextmanager
    async def engine_context(self) -> AsyncIterator[None]:
        """Manage the asynchronous engine lifecycle.

        This is called once at the application startup (see ``lifetime_functions``).

        Yields:
            ``None`` while the engine is available.
        """
        assert self._engine is None, "engine_context cannot be nested"

        # Set the pool_recycle to 30mn
        # That should prevent the problem of MySQL expiring connection
        # after 60mn by default
        pool_args: dict[str, Any] = {"pool_recycle": 60 * 30}
        # The sqlite dialects use StaticPool which does not accept these
        # arguments (sqlite is only used for testing)
        if not self._db_url.startswith("sqlite"):
            pool_args |= {
                "pool_size": self._pool_size,
                "max_overflow": self._max_overflow,
                "pool_timeout": self._pool_timeout,
            }
        engine = create_async_engine(self._db_url, **pool_args)
        self._engine = engine
        try:
            yield
        finally:
            self._engine = None
            await engine.dispose()

    @property
    def conn(self) -> AsyncConnection:
        """Return the active connection for the current transaction.

        Returns:
            The connection established by entering this database instance.

        Raises:
            RuntimeError: If accessed outside the database context.
        """
        if self._conn.get() is None:
            raise RuntimeError(f"{self.__class__} was used before entering")
        return cast(AsyncConnection, self._conn.get())

    async def __aenter__(self) -> Self:
        """Create a connection.

        This is called by the Dependency mechanism (see ``db_transaction``),
        It will create a new connection/transaction for each route call.

        Returns:
            This database instance with an active connection.

        Raises:
            SQLDBUnavailableError: If a connection cannot be established.
        """
        assert self._conn.get() is None, "BaseSQLDB context cannot be nested"
        try:
            self._conn.set(await self.engine.connect().__aenter__())
        except Exception as e:
            logger.warning(
                "Database connection failed for %s: %s",
                self.__class__.__name__,
                e,
                exc_info=True,
            )
            raise SQLDBUnavailableError(
                f"Cannot connect to {self.__class__.__name__}"
            ) from e

        return self

    async def __aexit__(self, exc_type, exc, tb):
        """Commit or roll back changes to a DB.

        Called when exiting a route.

        If there was no exception, the changes in the DB are committed.
        Otherwise, they are rolled back.

        Args:
            exc_type: Exception type raised in the context, or ``None``.
            exc: Exception raised in the context, or ``None``.
            tb: Traceback for the exception, or ``None``.
        """
        try:
            if exc_type is None:
                await self._conn.get().commit()
        finally:
            # If the commit fails, the connection must still be returned to
            # the pool, otherwise it leaks until garbage collected. The
            # context var must be cleared even if __aexit__ itself raises.
            try:
                await self._conn.get().__aexit__(exc_type, exc, tb)
            finally:
                self._conn.set(None)

    async def ping(self):
        """Check whether the connection to the DB is still working.

        We could enable the ``pre_ping`` in the engine, but this would be ran at
        every query.

        Raises:
            SQLDBUnavailableError: If the database connection is unavailable.
        """
        try:
            await self.conn.scalar(select(1))
        except OperationalError as e:
            raise SQLDBUnavailableError("Cannot ping the DB") from e

    async def _search(
        self,
        table: type[DeclarativeBase],
        parameters: list[str] | None,
        search: list[SearchSpec],
        sorts: list[SortSpec],
        *,
        distinct: bool = False,
        per_page: int = 100,
        page: int | None = None,
    ) -> tuple[int, list[dict[str, Any]]]:
        """Search for elements in a table."""
        # Find which columns to select
        columns = _get_columns(table.__table__, parameters)

        stmt = select(*columns)

        stmt = apply_search_filters(table.__table__, stmt, search)
        stmt = apply_sort_constraints(table.__table__, stmt, sorts)

        if distinct:
            stmt = stmt.distinct()

        # Calculate total count before applying pagination
        total_count_subquery = stmt.alias()
        total_count_stmt = select(func.count()).select_from(total_count_subquery)
        total = (await self.conn.execute(total_count_stmt)).scalar_one()

        # Apply pagination
        if page is not None:
            if page < 1:
                raise InvalidQueryError("Page must be a positive integer")
            if per_page < 1:
                raise InvalidQueryError("Per page must be a positive integer")
            stmt = stmt.offset((page - 1) * per_page).limit(per_page)

        # Execute the query
        return total, [
            dict(row._mapping) async for row in (await self.conn.stream(stmt))
        ]

    async def _summary(
        self,
        table: type[DeclarativeBase],
        group_by: list[str],
        search: list[SearchSpec],
    ) -> list[dict[str, str | int]]:
        """Get a summary of the elements of a table."""
        columns = _get_columns(table.__table__, group_by)

        pk_columns = list(inspect(table).primary_key)
        if not pk_columns:
            raise ValueError(
                "Model has no primary key and no count_column was provided."
            )
        count_col = pk_columns[0]

        stmt = select(*columns, func.count(count_col).label("count"))
        stmt = apply_search_filters(table.__table__, stmt, search)
        stmt = stmt.group_by(*columns)

        # Execute the query
        return [
            dict(row._mapping)
            async for row in (await self.conn.stream(stmt))
            if row._mapping["count"] > 0
        ]


class TimeResolution(StrEnum):
    """Precision levels accepted for partial datetime search values."""

    YEAR = "YEAR"
    MONTH = "MONTH"
    DAY = "DAY"
    HOUR = "HOUR"
    MINUTE = "MINUTE"
    SECOND = "SECOND"


def find_time_resolution(value):
    """Parse a datetime value and determine its specified precision.

    Args:
        value: Datetime object or string with year-to-second precision.

    Returns:
        A tuple of precision and normalized value. Precision is ``None`` for
        datetime objects and fully specified timestamp strings.

    Raises:
        InvalidQueryError: If a string value is not a supported datetime format.
    """
    if isinstance(value, datetime):
        return None, value
    if match := re.fullmatch(
        r"\d{4}(-\d{2}(-\d{2}(([ T])\d{2}(:\d{2}(:\d{2}(\.\d{1,6}Z?)?)?)?)?)?)?", value
    ):
        if match.group(6):
            precision, pattern = TimeResolution.SECOND, r"\1-\2-\3 \4:\5:\6"
        elif match.group(5):
            precision, pattern = TimeResolution.MINUTE, r"\1-\2-\3 \4:\5"
        elif match.group(3):
            precision, pattern = TimeResolution.HOUR, r"\1-\2-\3 \4"
        elif match.group(2):
            precision, pattern = TimeResolution.DAY, r"\1-\2-\3"
        elif match.group(1):
            precision, pattern = TimeResolution.MONTH, r"\1-\2"
        else:
            precision, pattern = TimeResolution.YEAR, r"\1"
        return (
            precision,
            re.sub(
                r"^(\d{4})-?(\d{2})?-?(\d{2})?[ T]?(\d{2})?:?(\d{2})?:?(\d{2})?\.?(\d{1,6})?Z?$",
                pattern,
                value,
            ),
        )

    raise InvalidQueryError(f"Cannot parse {value=}")


def _get_columns(table, parameters):
    columns = [x for x in table.columns]
    if parameters:
        if unrecognised_parameters := set(parameters) - set(table.columns.keys()):
            raise InvalidQueryError(
                f"Unrecognised parameters requested {unrecognised_parameters}"
            )
        columns = [c for c in columns if c.name in parameters]
    return columns


def _datetime_period_bounds(
    value_str: str, precision: TimeResolution
) -> tuple[datetime, datetime]:
    """Compute the inclusive start and exclusive end of a datetime period.

    For example, precision=TimeResolution.DAY and value_str="2025-08-25" returns:
        (datetime(2025, 8, 25, 0, 0), datetime(2025, 8, 26, 0, 0))
    """
    parse_formats = {
        TimeResolution.YEAR: "%Y",
        TimeResolution.MONTH: "%Y-%m",
        TimeResolution.DAY: "%Y-%m-%d",
        TimeResolution.HOUR: "%Y-%m-%d %H",
        TimeResolution.MINUTE: "%Y-%m-%d %H:%M",
        TimeResolution.SECOND: "%Y-%m-%d %H:%M:%S",
    }
    start = datetime.strptime(value_str, parse_formats[precision]).replace(
        tzinfo=timezone.utc
    )

    if precision == TimeResolution.YEAR:
        end = start.replace(year=start.year + 1)
    elif precision == TimeResolution.MONTH:
        end = (
            start.replace(year=start.year + 1, month=1)
            if start.month == 12
            else start.replace(month=start.month + 1)
        )
    elif precision == TimeResolution.DAY:
        end = start + timedelta(days=1)
    elif precision == TimeResolution.HOUR:
        end = start + timedelta(hours=1)
    elif precision == TimeResolution.MINUTE:
        end = start + timedelta(minutes=1)
    else:  # SECOND
        end = start + timedelta(seconds=1)

    return start, end


def _build_datetime_range_expr(
    column,
    operator: ScalarSearchOperator,
    start: datetime,
    end: datetime,
):
    """Build a sargable range expression for a single datetime period.

    Uses range predicates on the raw column so database indexes can be used.
    """
    if operator == ScalarSearchOperator.EQUAL:
        return and_(column >= start, column < end)
    if operator == ScalarSearchOperator.NOT_EQUAL:
        return or_(column < start, column >= end)
    if operator == ScalarSearchOperator.GREATER_THAN:
        return column >= end
    if operator == ScalarSearchOperator.LESS_THAN:
        return column < start
    raise InvalidQueryError(
        f"Operator '{operator}' is not supported for partial datetime values"
    )


def _build_datetime_range_multi_expr(
    column,
    operator: VectorSearchOperator,
    bounds: list[tuple[datetime, datetime]],
):
    """Build a sargable range expression for multiple datetime periods (IN/NOT IN)."""
    if operator == VectorSearchOperator.IN:
        return or_(*[and_(column >= s, column < e) for s, e in bounds])
    if operator == VectorSearchOperator.NOT_IN:
        return and_(*[or_(column < s, column >= e) for s, e in bounds])
    raise InvalidQueryError(
        f"Operator '{operator}' is not supported for partial datetime values"
    )


def apply_search_filters(table, stmt, search):
    """Apply search specifications to a SQLAlchemy select statement.

    Args:
        table: SQLAlchemy table whose columns are searchable.
        stmt: Select statement to constrain.
        search: Scalar and vector search specifications to apply.

    Returns:
        The statement with all search conditions applied.

    Raises:
        InvalidQueryError: If a column, operator, value, or datetime precision
            is invalid for the requested search.
    """
    for query in search:
        try:
            column = table.columns[query["parameter"]]
        except KeyError as e:
            raise InvalidQueryError(f"Unknown column {query['parameter']}") from e

        if isinstance(column.type, (DateTime, SmarterDateTime)):
            if "value" in query and isinstance(query["value"], str):
                resolution, value = find_time_resolution(query["value"])
                if resolution:
                    start, end = _datetime_period_bounds(value, resolution)
                    stmt = stmt.where(
                        _build_datetime_range_expr(
                            column, query["operator"], start, end
                        )
                    )
                    continue
                query["value"] = value

            if query.get("values"):
                resolutions, values = zip(
                    *map(find_time_resolution, query.get("values"))
                )
                if len(set(resolutions)) != 1:
                    raise InvalidQueryError(
                        f"Cannot mix different time resolutions in {query=}"
                    )
                if resolution := resolutions[0]:
                    bounds = [
                        _datetime_period_bounds(cast(str, v), resolution)
                        for v in values
                    ]
                    stmt = stmt.where(
                        _build_datetime_range_multi_expr(
                            column, query["operator"], bounds
                        )
                    )
                    continue
                query["values"] = values

        if query["operator"] == ScalarSearchOperator.EQUAL:
            expr = column == query["value"]
        elif query["operator"] == ScalarSearchOperator.NOT_EQUAL:
            expr = column != query["value"]
        elif query["operator"] == ScalarSearchOperator.GREATER_THAN:
            expr = column > query["value"]
        elif query["operator"] == ScalarSearchOperator.LESS_THAN:
            expr = column < query["value"]
        elif query["operator"] == VectorSearchOperator.IN:
            expr = column.in_(query["values"])
        elif query["operator"] == VectorSearchOperator.NOT_IN:
            expr = column.notin_(query["values"])
        elif query["operator"] == ScalarSearchOperator.LIKE:
            expr = column.like(query["value"])
        elif query["operator"] in "ilike":
            expr = column.ilike(query["value"])
        elif query["operator"] == ScalarSearchOperator.NOT_LIKE:
            expr = column.not_like(query["value"])
        elif query["operator"] == ScalarSearchOperator.REGEX:
            # We check the regex validity here
            try:
                re.compile(query["value"])
            except re.error as e:
                raise InvalidQueryError(f"Invalid regex {query['value']}") from e
            expr = column.regexp_match(query["value"])
        else:
            raise InvalidQueryError(f"Unknown filter {query=}")
        stmt = stmt.where(expr)
    return stmt


def apply_sort_constraints(table, stmt, sorts):
    """Apply sort specifications to a SQLAlchemy select statement.

    Args:
        table: SQLAlchemy table whose columns are sortable.
        stmt: Select statement to order.
        sorts: Sort specifications to apply.

    Returns:
        The statement with the requested ordering applied.

    Raises:
        InvalidQueryError: If a sort column or direction is invalid.
    """
    sort_columns = []
    for sort in sorts or []:
        try:
            column = table.columns[sort["parameter"]]
        except KeyError as e:
            raise InvalidQueryError(
                f"Cannot sort by {sort['parameter']}: unknown column"
            ) from e
        sorted_column = None
        if sort["direction"] == SortDirection.ASC:
            sorted_column = column.asc()
        elif sort["direction"] == SortDirection.DESC:
            sorted_column = column.desc()
        else:
            raise InvalidQueryError(f"Unknown sort {sort['direction']=}")
        sort_columns.append(sorted_column)
    if sort_columns:
        stmt = stmt.order_by(*sort_columns)
    return stmt


def uuid7_to_datetime(uuid: UUID | StdUUID | str) -> datetime:
    """Convert a UUIDv7 timestamp to a UTC datetime.

    Args:
        uuid: UUIDv7 value as a ``uuid_utils.UUID``, standard UUID, or string.

    Returns:
        UTC datetime represented by the UUID timestamp.

    Raises:
        ValueError: If the UUID is not version 7.
    """
    if isinstance(uuid, StdUUID):
        # Convert stdlib UUID to uuid_utils.UUID
        uuid = UUID(str(uuid))
    elif not isinstance(uuid, UUID):
        # Convert string or other types to uuid_utils.UUID
        uuid = UUID(uuid)
    if uuid.version != 7:
        raise ValueError(f"UUID {uuid} is not a UUIDv7")
    return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(
        milliseconds=uuid.timestamp
    )


def uuid7_from_datetime(dt: datetime, *, randomize: bool = True) -> UUID:
    """Generate a UUIDv7 corresponding to the given datetime.

    If randomize is True, the standard uuid7 function is used resulting in the
    lowest 62-bits being random. If randomize is False, the UUIDv7 will be the
    lowest possible UUIDv7 for the given datetime.

    Args:
        dt: Datetime whose timestamp should be encoded.
        randomize: Whether to randomize the UUID bits below the timestamp.

    Returns:
        UUIDv7 encoding the datetime timestamp.
    """
    # astimezone preserves datetime.timestamp's local-time interpretation of
    # naive datetimes while allowing exact integer arithmetic for aware values.
    delta = dt.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    nanoseconds = (
        delta.days * 86_400 + delta.seconds
    ) * 1_000_000_000 + delta.microseconds * 1_000
    if randomize:
        uuid = uuid7(nanoseconds=nanoseconds)
    else:
        milliseconds = nanoseconds // 1_000_000
        # Build the 128-bit UUIDv7 layout from RFC 9562 directly, with every
        # random bit set to zero:
        #   bits 127-80: 48-bit Unix timestamp in milliseconds
        #   bits  79-76: version (7)
        #   bits  75-64: rand_a (0)
        #   bits  63-62: variant (0b10, i.e. RFC 9562)
        #   bits  61-0:  rand_b (0)
        uuid = UUID(int=(milliseconds << 80) | (7 << 76) | (2 << 62))
    return uuid
