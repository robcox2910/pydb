# CSV Import & Export

## Trading Cards with the Outside World

So far, all our data lives inside PyDB. But what if you have a
spreadsheet full of Pokémon stats, or you want to share your database
with a friend who uses Excel?

**CSV** (Comma-Separated Values) is the universal language of
spreadsheets. It's a plain text file where each line is a row and
values are separated by commas:

```
name,type,power
Pikachu,Electric,55
Charmander,Fire,52
Squirtle,Water,48
```

Almost every tool can read and write CSV -- Excel, Google Sheets,
Python, and now PyDB.

## Exporting and Importing

`export_table` writes a table out to a CSV file, and `import_csv` reads a
CSV file into a table. Both tell you how many rows they handled.

```python
import tempfile
from pathlib import Path

from pydb.csv_io import export_table, import_csv
from pydb.schema import Column, Schema
from pydb.table import Table
from pydb.types import DataType

schema = Schema(columns=[
    Column("name", DataType.TEXT),
    Column("type", DataType.TEXT),
    Column("power", DataType.INTEGER),
])
cards = Table(name="cards", schema=schema)
cards.insert({"name": "Pikachu", "type": "Electric", "power": 55})
cards.insert({"name": "Charmander", "type": "Fire", "power": 52})

with tempfile.TemporaryDirectory() as tmp:
    path = Path(tmp) / "cards.csv"
    print("exported:", export_table(cards, path))
    print(path.read_text())

    # Read the file into a brand-new, empty table.
    copy = Table(name="copy", schema=schema)
    print("imported:", import_csv(copy, path))
    print([row["power"] for row in copy.select()])
```

Output:

```
exported: 2
"name","type","power"
"Pikachu","Electric","55"
"Charmander","Fire","52"

imported: 2
[55, 52]
```

The first line of the file is the **header** (column names), and each
line after that is one record from the table.

The CSV header uses the table's column names. A header column the table
doesn't have is skipped. Values are automatically converted to the right
type -- "55" becomes the integer `55`. In a BOOLEAN column, "true", "1"
or "yes" (in any mix of capitals) becomes `True`, and any other text
becomes `False`.

## Empty Fields and NULL

A [NULL](null.md) and an empty piece of text (`""`) are different things,
but in a CSV file both look like nothing between two commas. PyDB tells
them apart with **quotes**: it writes every real value in quotes, and
NULL as a *bare* empty field with no quotes at all.

```
"name","note"
"Pikachu",          <- note is NULL (unknown)
"Raichu",""         <- note is the empty string
```

Importing, PyDB reads the file the same way:

- A bare empty field is NULL, whatever the column type.
- A quoted `""` is the empty string in a TEXT column, and NULL in any
  other column (an empty number is no number at all).
- Unquoted values, as in a hand-written file, still work.
- An empty field in a NOT NULL column is an error (a quoted `""` is fine
  in a NOT NULL TEXT column), and a nullable column missing from the
  header is NULL in every imported row.

One corner case: a table with a **single** column can't export a row
whose value is NULL -- that row would be a completely blank line, which
CSV readers skip -- so `export_table` raises a `CSVError` instead.

## What We Test

- Exporting creates a valid CSV file with headers.
- Importing adds rows with correct type conversion.
- Round-trip (export → import) preserves all data.
- Missing files raise a clear error.
- Wrong types raise a clear error with the row number.
- NULL is exported as a bare empty field and `""` as a quoted one, and
  both come back exactly -- even several NULLs in a UNIQUE TEXT column.

## Next Up

Head to [Write-Ahead Log](wal.md) to learn how databases survive crashes.
