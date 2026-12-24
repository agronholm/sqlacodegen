from __future__ import annotations

import re
import sys
from collections.abc import Collection, Mapping
from typing import Any, Literal, cast

from sqlalchemy import PrimaryKeyConstraint, UniqueConstraint, inspect
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.sql import ClauseElement
from sqlalchemy.sql.elements import TextClause
from sqlalchemy.sql.schema import (
    CheckConstraint,
    Column,
    ColumnCollectionConstraint,
    Constraint,
    ForeignKeyConstraint,
    Index,
    MetaData,
    Table,
)

_re_postgresql_nextval_sequence = re.compile(r"nextval\('(.+)'::regclass\)")
_re_postgresql_sequence_delimiter = re.compile(r'(.*?)([."]|$)')


def get_column_names(constraint: ColumnCollectionConstraint) -> list[str]:
    return list(constraint.columns.keys())


def get_constraint_sort_key(constraint: Constraint) -> str:
    if isinstance(constraint, CheckConstraint):
        return f"C{constraint.sqltext}"
    elif isinstance(constraint, ColumnCollectionConstraint):
        return constraint.__class__.__name__[0] + repr(get_column_names(constraint))
    else:
        return str(constraint)


def get_compiled_expression(statement: ClauseElement, bind: Engine | Connection) -> str:
    """Return the statement in a form where any placeholders have been filled in."""
    return str(statement.compile(bind, compile_kwargs={"literal_binds": True}))


def get_common_fk_constraints(
    table1: Table, table2: Table
) -> set[ForeignKeyConstraint]:
    """
    Return a set of foreign key constraints the two tables have against each other.

    """
    c1 = {
        c
        for c in table1.constraints
        if isinstance(c, ForeignKeyConstraint) and c.elements[0].column.table == table2
    }
    c2 = {
        c
        for c in table2.constraints
        if isinstance(c, ForeignKeyConstraint) and c.elements[0].column.table == table1
    }
    return c1.union(c2)


def uses_default_name(constraint: Constraint | Index) -> bool:
    if not constraint.name or constraint.table is None:
        return True

    table = constraint.table
    values: dict[str, Any] = {
        "table_name": table.name,
        "constraint_name": constraint.name,
    }
    if isinstance(constraint, (Index, ColumnCollectionConstraint)):
        values.update(
            {
                "column_0N_name": "".join(col.name for col in constraint.columns),
                "column_0_N_name": "_".join(col.name for col in constraint.columns),
                "column_0N_label": "".join(
                    col.label(col.name).name for col in constraint.columns
                ),
                "column_0_N_label": "_".join(
                    col.label(col.name).name for col in constraint.columns
                ),
                "column_0N_key": "".join(
                    col.key for col in constraint.columns if col.key
                ),
                "column_0_N_key": "_".join(
                    col.key for col in constraint.columns if col.key
                ),
            }
        )
        if constraint.columns:
            columns = constraint.columns.values()
            values.update(
                {
                    "column_0_name": columns[0].name,
                    "column_0_label": columns[0].label(columns[0].name).name,
                    "column_0_key": columns[0].key,
                }
            )

    key: Literal["fk", "pk", "ix", "ck", "uq"]
    if isinstance(constraint, Index):
        key = "ix"
    elif isinstance(constraint, CheckConstraint):
        key = "ck"
    elif isinstance(constraint, UniqueConstraint):
        key = "uq"
    elif isinstance(constraint, PrimaryKeyConstraint):
        key = "pk"
    elif isinstance(constraint, ForeignKeyConstraint):
        key = "fk"
        values.update(
            {
                "referred_table_name": constraint.referred_table,
                "referred_column_0_name": constraint.elements[0].column.name,
                "referred_column_0N_name": "".join(
                    fk.column.name for fk in constraint.elements
                ),
                "referred_column_0_N_name": "_".join(
                    fk.column.name for fk in constraint.elements
                ),
                "referred_column_0_label": constraint.elements[0]
                .column.label(constraint.elements[0].column.name)
                .name,
                "referred_fk.column_0N_label": "".join(
                    fk.column.label(fk.column.name).name for fk in constraint.elements
                ),
                "referred_fk.column_0_N_label": "_".join(
                    fk.column.label(fk.column.name).name for fk in constraint.elements
                ),
                "referred_fk.column_0_key": constraint.elements[0].column.key,
                "referred_fk.column_0N_key": "".join(
                    fk.column.key for fk in constraint.elements if fk.column.key
                ),
                "referred_fk.column_0_N_key": "_".join(
                    fk.column.key for fk in constraint.elements if fk.column.key
                ),
            }
        )
    else:
        raise TypeError(f"Unknown constraint type: {constraint.__class__.__qualname__}")

    try:
        convention = cast(
            Mapping[str, str],
            table.metadata.naming_convention,
        )[key]
        return constraint.name == (convention % values)
    except KeyError:
        return False


def is_single_column_index(index: Index) -> bool:
    """Tell if the index can be rendered as ``index=True`` on its only column."""
    exprs = index.expressions
    return len(exprs) == 1 and isinstance(exprs[0], Column) and uses_default_name(index)


def is_assumed_autoincrement(column: Column[Any]) -> bool:
    """Tell if SQLAlchemy would autoincrement the column were its flag left out."""
    table = column.table.to_metadata(MetaData())
    copied_column = table.columns[column.key]
    copied_column.autoincrement = "auto"
    return table.autoincrement_column is copied_column


def render_callable(
    name: str,
    *args: object,
    kwargs: Mapping[str, object] | None = None,
    indentation: str = "",
) -> str:
    """
    Render a function call.

    :param name: name of the callable
    :param args: positional arguments
    :param kwargs: keyword arguments
    :param indentation: if given, each argument will be rendered on its own line with
        this value used as the indentation

    """
    if kwargs:
        args += tuple(f"{key}={value}" for key, value in kwargs.items())

    if indentation:
        prefix = f"\n{indentation}"
        suffix = "\n"
        delimiter = f",\n{indentation}"
    else:
        prefix = suffix = ""
        delimiter = ", "

    rendered_args = delimiter.join(str(arg) for arg in args)
    return f"{name}({prefix}{rendered_args}{suffix})"


def qualified_table_name(table: Table) -> str:
    if table.schema:
        return f"{table.schema}.{table.name}"
    else:
        return str(table.name)


def get_table_schemas(engine: Engine, metadata: MetaData) -> dict[str, str | None]:
    """Return the schema of each table that was reflected without one, by its name."""
    if engine.dialect.name == "postgresql":
        # A name without a schema refers to the first table by that name on the search
        # path, which can have more schemas than the default one
        with engine.connect() as connection:
            result = connection.exec_driver_sql(
                "SELECT c.relname, n.nspname FROM pg_catalog.pg_class c "
                "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                "WHERE pg_catalog.pg_table_is_visible(c.oid)"
            )
            return {name: schema for name, schema in result}

    default_schema = inspect(engine).default_schema_name
    return {t.name: default_schema for t in metadata.tables.values() if not t.schema}


def merge_duplicate_tables(
    metadata: MetaData,
    table_schemas: Mapping[str, str | None],
    named_schemas: Collection[str | None],
) -> None:
    """
    Merge the tables that were reflected both with and without their schema.

    A foreign key from another schema can add its target to the metadata a second
    time. PostgreSQL leaves out the schema of a target that is visible on the search
    path, and other databases name the schema of a target in the default schema.

    The table with the schema is kept if that schema was reflected by name, and the one
    without it otherwise. Foreign keys to the removed table are pointed at the kept one.

    :param table_schemas: the schema of each table that was reflected without one, by
        its name
    :param named_schemas: the schemas that were reflected by name

    """
    duplicates: dict[Table, Table] = {}
    for unqualified in metadata.tables.values():
        schema = table_schemas.get(unqualified.name)
        qualified = metadata.tables.get(f"{schema}.{unqualified.name}")
        if unqualified.schema or not schema or qualified is None:
            continue

        if schema in named_schemas:
            duplicates[unqualified] = qualified
        else:
            duplicates[qualified] = unqualified

    for table in metadata.tables.values():
        for constraint in table.foreign_key_constraints:
            target = duplicates.get(constraint.referred_table)
            if target is None:
                continue

            table.constraints.remove(constraint)
            for foreign_key in constraint.elements:
                table.foreign_keys.remove(foreign_key)
                foreign_key.parent.foreign_keys.remove(foreign_key)

            table.append_constraint(
                ForeignKeyConstraint(
                    constraint.column_keys,
                    [target.c[fk.column.name] for fk in constraint.elements],
                    name=constraint.name,
                    onupdate=constraint.onupdate,
                    ondelete=constraint.ondelete,
                    deferrable=constraint.deferrable,
                    initially=constraint.initially,
                    match=constraint.match,
                    comment=constraint.comment,
                    **constraint.dialect_kwargs,
                )
            )

    for table in duplicates:
        metadata.remove(table)


def decode_postgresql_sequence(clause: TextClause) -> tuple[str | None, str | None]:
    match = _re_postgresql_nextval_sequence.match(clause.text)
    if not match:
        return None, None

    schema: str | None = None
    sequence: str = ""
    in_quotes = False
    for part in _re_postgresql_sequence_delimiter.finditer(match.group(1)):
        sequence += part.group(1)
        if part.group(2) == '"':
            in_quotes = not in_quotes
        elif part.group(2) == ".":
            if in_quotes:
                sequence += "."
            else:
                schema, sequence = sequence, ""

    return schema, sequence


def get_stdlib_module_names() -> set[str]:
    return set(sys.builtin_module_names) | set(sys.stdlib_module_names)
