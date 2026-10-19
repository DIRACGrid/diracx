"""Environment variables holding the URLs of the registered databases."""

from __future__ import annotations

__all__ = ["db_env_var", "missing_db_env_vars"]

from collections.abc import Collection, Iterable

from diracx.core.extensions import DiracEntryPoint, entry_point_name
from diracx.core.settings import FactorySettings

from .os.utils import BaseOSDB
from .sql.utils import BaseSQLDB


def db_env_var(db_class: type[BaseSQLDB] | type[BaseOSDB]) -> str | None:
    """Return the variable holding the URL of a database class.

    The variable is named after the entry point rather than the class, so
    an extension's override shares the variable of the database it replaces.

    Returns:
        The variable name, or None if the class is not registered as an entry
        point: no variable can enable it.
    """
    if issubclass(db_class, BaseSQLDB):
        db_name = entry_point_name(db_class, DiracEntryPoint.SQL_DB)
        return db_name and FactorySettings.sql_db_env_var(db_name)
    db_name = entry_point_name(db_class, DiracEntryPoint.OS_DB)
    return db_name and FactorySettings.os_db_env_var(db_name)


def missing_db_env_vars(
    db_classes: Iterable[type[BaseSQLDB] | type[BaseOSDB]],
    sql_db_names: Collection[str],
    os_db_names: Collection[str],
) -> set[str]:
    """Return the variables to set so that the given databases have a URL.

    Args:
        db_classes: Database classes that an enabled component uses.
        sql_db_names: Names of the SQL databases that have a URL.
        os_db_names: Names of the OpenSearch databases that have a URL.

    Returns:
        The variable of every registered database without a URL.
    """
    configured = {FactorySettings.sql_db_env_var(name) for name in sql_db_names} | {
        FactorySettings.os_db_env_var(name) for name in os_db_names
    }
    return {
        env_var
        for db_class in db_classes
        if (env_var := db_env_var(db_class)) and env_var not in configured
    }
