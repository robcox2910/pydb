"""CSV import and export for PyDB tables.

Load data from a spreadsheet (CSV file) into a table, or export a
table's data to a CSV file. This bridges PyDB to the real world --
kids can import their own data or share it with other tools.

NULL and the empty string look alike in a CSV file, so PyDB tells them
apart with quotes (``csv.QUOTE_NOTNULL``). Every real value is written in
quotes -- ``"Pikachu"``, ``"55"``, and the empty string as ``""`` -- while
NULL is a *bare* empty field with no quotes at all::

    "name","note"
    "a",          <- note is NULL
    "b",""        <- note is the empty string

Reading, a bare empty field is NULL. A quoted ``""`` is the empty string
in a TEXT column and NULL in any other column (an empty number is no
number). Unquoted values from a hand-written file still work. An empty
field in a NOT NULL column that is not TEXT is an error, and so is a bare
empty field in a NOT NULL TEXT column.

A BOOLEAN cell must be one of ``true``/``false``, ``1``/``0`` or
``yes``/``no`` (any mix of capitals). Anything else, like the typo
``ture``, is an error naming the row and column.
"""

import csv
from datetime import date
from pathlib import Path
from typing import cast

from pydb.errors import PyDBError, SchemaError
from pydb.record import Value
from pydb.table import Table
from pydb.types import DataType, from_iso, to_iso


class CSVError(PyDBError):
    """Raise when a CSV operation fails."""


TRUE_SPELLINGS = frozenset({"true", "1", "yes"})
"""BOOLEAN cell spellings that mean True (checked without caring about case)."""

FALSE_SPELLINGS = frozenset({"false", "0", "no"})
"""BOOLEAN cell spellings that mean False (checked without caring about case)."""


def export_table(table: Table, file_path: str | Path) -> int:
    """Export a table's data to a CSV file.

    Args:
        table: The table to export.
        file_path: The output file path.

    Returns:
        The number of rows written.

    Raises:
        CSVError: If a row cannot be written -- a one-column row holding
            NULL would be a blank line, which CSV readers skip.

    """
    path = Path(file_path)
    columns = table.schema.column_names
    records = table.select()

    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f, quoting=csv.QUOTE_NOTNULL)
        writer.writerow(columns)
        for record in records:
            try:
                writer.writerow([_cell(record[col]) for col in columns])
            except csv.Error as exc:  # a lone NULL would be a blank line
                msg = (
                    f"Record {record.record_id}: a one-column row of NULL cannot be written ({exc})"
                )
                raise CSVError(msg) from exc

    return len(records)


def _cell(value: Value) -> Value:
    """Return the CSV cell for a value (dates become ISO text; NULL stays None)."""
    return to_iso(value) if isinstance(value, date) else value


def import_csv(table: Table, file_path: str | Path) -> int:
    """Import data from a CSV file into an existing table.

    The CSV file's first row must be a header with column names that
    match the table's schema. Values are coerced to the column's
    data type.

    Args:
        table: The table to import into.
        file_path: The input CSV file path.

    Returns:
        The number of rows imported.

    Raises:
        CSVError: If the file can't be read or values don't match.

    """
    path = Path(file_path)
    if not path.exists():
        msg = f"CSV file not found: {path}"
        raise CSVError(msg)

    type_map = {col.name: col.data_type for col in table.schema.columns}

    count = 0
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f, quoting=csv.QUOTE_NOTNULL)
        for row_num, row in enumerate(reader, start=2):  # Row 2 = first data row.
            values: dict[str, Value] = {}
            for col_name, raw_value in row.items():
                if col_name is None or col_name not in type_map:
                    continue
                values[col_name] = _coerce_value(raw_value, type_map[col_name], col_name, row_num)
            try:
                table.insert(values)
            except Exception as exc:
                msg = f"Row {row_num}: {exc}"
                raise CSVError(msg) from exc
            count += 1

    return count


def _parse_bool(raw: str) -> bool:
    """Return the boolean a CSV cell spells, or raise ValueError for anything else.

    A typo like ``ture`` must not quietly become False, so only the
    spellings in ``TRUE_SPELLINGS`` and ``FALSE_SPELLINGS`` are accepted.
    """
    word = raw.strip().lower()
    if word in TRUE_SPELLINGS:
        return True
    if word in FALSE_SPELLINGS:
        return False
    msg = f"not a boolean: {raw!r}"
    raise ValueError(msg)


def _coerce_value(raw: str | None, data_type: DataType, col_name: str, row_num: int) -> Value:
    """Convert a CSV string value to the correct Python type.

    Args:
        raw: The raw string from the CSV (None for a bare empty field).
        data_type: The expected data type.
        col_name: The column name (for error messages).
        row_num: The CSV row number (for error messages).

    Returns:
        The coerced value: NULL for a bare empty field, and for any empty
        field outside TEXT.

    Raises:
        CSVError: If the value can't be converted.

    """
    if raw is None or (not raw and data_type is not DataType.TEXT):
        return None
    try:
        match data_type:
            case DataType.TEXT:
                return raw
            case DataType.INTEGER:
                return int(raw)
            case DataType.FLOAT:
                return float(raw)
            case DataType.BOOLEAN:
                return _parse_bool(raw)
            case DataType.DATE | DataType.TIMESTAMP:
                return cast(Value, from_iso(raw, data_type))
    except (ValueError, TypeError, SchemaError) as exc:
        msg = f"Row {row_num}: cannot convert {raw!r} to {data_type.value} for column {col_name!r}"
        raise CSVError(msg) from exc
    msg = f"Unsupported data type: {data_type}"  # pragma: no cover
    raise CSVError(msg)  # pragma: no cover
