---
title: "How a database query engine works"
description: "How a query engine runs SELECT with WHERE, ORDER BY and LIMIT against a table, explained as asking a librarian."
---

# Query Engine

## Asking the Librarian

You've got your card binder (table), your card catalog (index), and your
notebook on the shelf (storage engine). Now you need a way to **ask
questions** about your cards.

Imagine walking up to a librarian and saying:

> "Show me all the Pokémon cards with power greater than 50, sorted by
> name, but only the first 3."

The librarian doesn't just guess -- they follow a clear plan:

1. **What** do you want? → The cards (which table).
2. **Which ones** match? → Power > 50 (the filter).
3. **What order?** → Sorted by name.
4. **How many?** → Only the first 3.

A **query engine** does the same thing. It takes a structured question
(called a **query**), breaks it into steps, and executes them against
your tables.

## The Two Halves

### 1. The Query (the question)

A query is a Python object that describes what you want:

```python
from pydb.query import Query, Condition, Operator, OrderBy

query = Query(
    table="cards",
    columns=["name", "power"],                    # What columns to show
    where=Condition("power", Operator.GT, 50),    # Which rows match
    order_by=OrderBy("name"),                     # What order
    limit=3,                                      # How many
)
```

### 2. The Executor (the librarian)

The executor takes a query and a database, then returns results. Here is
a whole program you can run: it makes a database with three cards, then
asks our question.

```python
import tempfile
from pathlib import Path

from pydb.database import Database
from pydb.executor import execute
from pydb.query import Condition, Operator, OrderBy, Query
from pydb.schema import Column, Schema
from pydb.types import DataType

with tempfile.TemporaryDirectory() as tmp:
    database = Database(Path(tmp) / "cards")
    cards = database.create_table("cards", Schema(columns=[
        Column("name", DataType.TEXT),
        Column("type", DataType.TEXT),
        Column("power", DataType.INTEGER),
    ]))
    cards.insert({"name": "Pikachu", "type": "Electric", "power": 55})
    cards.insert({"name": "Charmander", "type": "Fire", "power": 52})
    cards.insert({"name": "Squirtle", "type": "Water", "power": 48})

    query = Query(
        table="cards",
        columns=["name", "power"],
        where=Condition("power", Operator.GT, 50),
        order_by=OrderBy("name"),
        limit=3,
    )
    print(execute(query, database))
```

Output:

```
[{'name': 'Charmander', 'power': 52}, {'name': 'Pikachu', 'power': 55}]
```

Squirtle is left out (48 is not more than 50), and the other two come
back sorted by name.

## Conditions (the WHERE clause)

A condition is a simple rule: **column**, **operator**, **value**.

| Operator | Meaning | Example |
|----------|---------|---------|
| `=` | Equals | `name = "Pikachu"` |
| `!=` | Not equals | `type != "Fire"` |
| `>` | Greater than | `power > 50` |
| `>=` | Greater or equal | `power >= 50` |
| `<` | Less than | `power < 30` |
| `<=` | Less or equal | `power <= 30` |

You can also combine conditions:

```python
from pydb.query import And, Condition, Operator

# Power > 50 AND type = "Electric"
where = And(
    Condition("power", Operator.GT, 50),
    Condition("type", Operator.EQ, "Electric"),
)
```

## Projections (the SELECT clause)

**Projection** is a fancy word for "which columns do you want to see?"
If you only care about names and powers, you don't need to see every
column:

```
All columns:    name, type, power, rarity
Projected:      name, power
```

It's like covering up columns on a spreadsheet -- the data is still
there, you just choose which parts to show.

## Ordering and Limits

- **ORDER BY** sorts the results (ascending by default, or descending).
- **LIMIT** caps how many results you get back -- useful when you only
  want the "top 3" or "first 10".

## What We Test

- A query with no WHERE returns all rows.
- A query with a WHERE condition filters correctly for each operator.
- AND conditions require both sides to be true.
- OR conditions require at least one side to be true.
- Column projection returns only the requested columns.
- ORDER BY sorts results correctly (ascending and descending).
- LIMIT caps the number of results.
- Querying a non-existent table raises an error.
- Using an unknown column in WHERE raises an error.

## What's Next

Writing queries as Python objects works, but wouldn't it be nicer to
just type `SELECT name, power FROM cards WHERE power > 50`? That's what
the **SQL parser** does -- head to [SQL Parser](sql-parser.md) to learn
how we turn text into query objects.
