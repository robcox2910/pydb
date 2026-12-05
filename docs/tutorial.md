---
title: "Build your own database in Python, step by step"
description: "A hands-on tutorial: build a tiny table store in about 75 lines of plain Python, with inserts, a SELECT with a WHERE filter, and an index that skips the full table scan."
---

# Build your own database, step by step

In this tutorial you'll write a tiny database table from nothing, in about
75 lines of plain Python. No libraries, nothing to install: just Python 3.10
or newer and a text editor.

By the end you'll have a binder of trading cards that you can add cards to,
ask questions of ("which cards have power over 50?"), and search quickly
with an index, plus a little `explain` that tells you whether it read the
whole binder or went straight to the right card. PyDB, the full project
these docs describe, is the grown-up version of what you're about to write.

Make a new file called `tiny_db.py` and build it up as you go.

## Step 1: A Table Is a Binder of Rows

A table holds rows, and every row has the same columns. Our cards each
have a name, a type and a power. In Python a row can simply be a
dictionary, like `{"name": "Pikachu", "type": "Electric", "power": 55}`.

The table keeps its rows in another dictionary, keyed by a row ID. Each
new row gets the next number, so the first card is row 1, the second is
row 2, and so on. The table also checks that every row has exactly the
right columns, so a card with a typo in it gets turned away at the door.

```python
class Table:
    """A tiny table: numbered rows, a WHERE filter and optional indexes."""

    def __init__(self, name, columns):
        self.name = name
        self.columns = columns
        self.rows = {}  # row id -> {column: value}
        self.next_id = 1
        self.indexes = {}  # column -> {value: [row ids]}
        self.checked = 0  # how many rows the last query looked at

    def insert(self, row):
        """Add a row, give it the next ID, and keep every index up to date."""
        if set(row) != set(self.columns):
            raise ValueError(f"{self.name} rows need the columns {self.columns}")
        row_id = self.next_id
        self.next_id += 1
        self.rows[row_id] = row
        for column, index in self.indexes.items():
            index.setdefault(row[column], []).append(row_id)
        return row_id
```

Ignore `self.indexes` and `self.checked` for now. You'll use them in steps
3 and 4, and the little loop at the end of `insert` will make sense then.

Try it:

```python
cards = Table("cards", ["name", "type", "power"])
print(cards.insert({"name": "Pikachu", "type": "Electric", "power": 55}))
print(cards.insert({"name": "Raichu", "type": "Electric", "power": 90}))
print(cards.insert({"name": "Charmander", "type": "Fire", "power": 52}))
print(cards.rows[2])
```

```text
1
2
3
{'name': 'Raichu', 'type': 'Electric', 'power': 90}
```

Each insert hands back the new row's ID, and you can fetch a row by its ID
straight from the dictionary.

## Step 2: Ask a Question With WHERE

In SQL you'd write `SELECT * FROM cards WHERE power > 60` to get the
strong cards. The WHERE part is a test that each row either passes or
fails. In Python that test can be a small function that takes a row and
returns `True` or `False`, and `lambda` lets you write one in a single
line.

`select` walks through every row, runs the test, and keeps the rows that
pass. It also counts how many rows it looked at, which will matter in a
moment. Add this method to `Table`:

<!-- fmt:off -->
```python
    def select(self, where=None):
        """Return every row that passes the WHERE test, checking them one by one."""
        self.checked = 0
        results = []
        for row in self.rows.values():
            self.checked += 1
            if where is None or where(row):
                results.append(row)
        return results
```
<!-- fmt:on -->

Try it on the three cards:

```python
strong = cards.select(where=lambda row: row["power"] > 60)
print([row["name"] for row in strong], cards.checked)
```

```text
['Raichu'] 3
```

Only Raichu has power over 60, and `select` had to look at all 3 rows to
be sure. Leave out `where` and you get every row back, like
`SELECT * FROM cards`.

## Step 3: Build an Index

Checking every row is fine for 3 cards. Now give the binder a thousand
Magikarp and look for Raichu again:

```python
for number in range(1, 1001):
    cards.insert({"name": f"Magikarp #{number}", "type": "Water", "power": 10})
found = cards.select(where=lambda row: row["name"] == "Raichu")
print(found, cards.checked)
```

```text
[{'name': 'Raichu', 'type': 'Electric', 'power': 90}] 1003
```

It found Raichu, but it read all 1003 rows to do it. It can't stop at the
first match either, because there might be a second Raichu further down.
Reading every row like this is called a full table scan.

The fix is the same one a textbook uses. At the back of the book there's
an index that lists each topic with its page numbers, so you jump straight
to the right page. Our index is a dictionary from a column's value to the
IDs of the rows that have it. A value can be on more than one row (lots of
cards are Water cards), so each entry is a list of IDs.

`create_index` builds that dictionary by reading every row once, up front.
After that, the loop you already wrote at the end of `insert` adds each new
row to every index, so the index never falls out of date. Add this method:

<!-- fmt:off -->
```python
    def create_index(self, column):
        """Build an index on one column: a dict from each value to its row IDs."""
        index = {}
        for row_id, row in self.rows.items():
            index.setdefault(row[column], []).append(row_id)
        self.indexes[column] = index
```
<!-- fmt:on -->

Build one on the type column and peek inside:

```python
cards.create_index("type")
print(cards.indexes["type"]["Electric"])
print(len(cards.indexes["type"]["Water"]))
```

```text
[1, 2]
1000
```

The Electric cards are rows 1 and 2, and all thousand Magikarp are filed
under Water.

## Step 4: Use the Index, and Explain the Plan

Now a `find` method that looks for rows where a column equals a value. If
there's an index on that column, it looks the value up in the index and
fetches just those rows. If there isn't, it falls back to a full table
scan with `select`. Either way you get the same rows back, and
`self.checked` tells you how much work it took.

Real databases have a command called `EXPLAIN` that tells you which of
these routes a query will take before it runs. PyDB has one too, and
yours can do a small version of it. Add both methods:

<!-- fmt:off -->
```python
    def explain(self, column):
        """Say how find would look for a value in this column."""
        if column in self.indexes:
            return f"Index lookup on {self.name}.{column}"
        return f"Full table scan on {self.name}"

    def find(self, column, value):
        """Return the rows where a column equals a value, using an index if there is one."""
        if column not in self.indexes:
            return self.select(where=lambda row: row[column] == value)
        row_ids = self.indexes[column].get(value, [])
        self.checked = len(row_ids)
        return [self.rows[row_id] for row_id in row_ids]
```
<!-- fmt:on -->

Try it on the type index from step 3, and on power, which has no index:

```python
print(cards.explain("type"))
print(cards.find("type", "Electric"), cards.checked)
print(cards.explain("power"))
```

```text
Index lookup on cards.type
[{'name': 'Pikachu', 'type': 'Electric', 'power': 55}, {'name': 'Raichu', 'type': 'Electric', 'power': 90}] 2
Full table scan on cards
```

Both Electric cards, and only 2 rows checked out of 1003.

## The Whole Program

Here's everything together, with a demo at the bottom that fills the
binder, runs a WHERE query, then looks for Charmander before and after
adding an index on the name column. Save it as `tiny_db.py` and run
`python tiny_db.py`:

<!-- tutorial:program:start -->
```python
class Table:
    """A tiny table: numbered rows, a WHERE filter and optional indexes."""

    def __init__(self, name, columns):
        self.name = name
        self.columns = columns
        self.rows = {}  # row id -> {column: value}
        self.next_id = 1
        self.indexes = {}  # column -> {value: [row ids]}
        self.checked = 0  # how many rows the last query looked at

    def insert(self, row):
        """Add a row, give it the next ID, and keep every index up to date."""
        if set(row) != set(self.columns):
            raise ValueError(f"{self.name} rows need the columns {self.columns}")
        row_id = self.next_id
        self.next_id += 1
        self.rows[row_id] = row
        for column, index in self.indexes.items():
            index.setdefault(row[column], []).append(row_id)
        return row_id

    def select(self, where=None):
        """Return every row that passes the WHERE test, checking them one by one."""
        self.checked = 0
        results = []
        for row in self.rows.values():
            self.checked += 1
            if where is None or where(row):
                results.append(row)
        return results

    def create_index(self, column):
        """Build an index on one column: a dict from each value to its row IDs."""
        index = {}
        for row_id, row in self.rows.items():
            index.setdefault(row[column], []).append(row_id)
        self.indexes[column] = index

    def explain(self, column):
        """Say how find would look for a value in this column."""
        if column in self.indexes:
            return f"Index lookup on {self.name}.{column}"
        return f"Full table scan on {self.name}"

    def find(self, column, value):
        """Return the rows where a column equals a value, using an index if there is one."""
        if column not in self.indexes:
            return self.select(where=lambda row: row[column] == value)
        row_ids = self.indexes[column].get(value, [])
        self.checked = len(row_ids)
        return [self.rows[row_id] for row_id in row_ids]


if __name__ == "__main__":
    cards = Table("cards", ["name", "type", "power"])
    cards.insert({"name": "Pikachu", "type": "Electric", "power": 55})
    cards.insert({"name": "Raichu", "type": "Electric", "power": 90})
    cards.insert({"name": "Charmander", "type": "Fire", "power": 52})
    for number in range(1, 1001):
        cards.insert({"name": f"Magikarp #{number}", "type": "Water", "power": 10})
    print(len(cards.rows), "cards in the binder")

    strong = cards.select(where=lambda row: row["power"] > 50)
    print("Power over 50:", [row["name"] for row in strong], "| rows checked:", cards.checked)

    print(cards.explain("name"))
    print("  found", cards.find("name", "Charmander"), "| rows checked:", cards.checked)

    cards.create_index("name")
    print(cards.explain("name"))
    print("  found", cards.find("name", "Charmander"), "| rows checked:", cards.checked)

    cards.insert({"name": "Mew", "type": "Psychic", "power": 100})
    print("  found", cards.find("name", "Mew"), "| rows checked:", cards.checked)
    print("  found", cards.find("name", "Mewtwo"), "| rows checked:", cards.checked)
```
<!-- tutorial:program:end -->

<!-- tutorial:output:start -->
```text
1003 cards in the binder
Power over 50: ['Pikachu', 'Raichu', 'Charmander'] | rows checked: 1003
Full table scan on cards
  found [{'name': 'Charmander', 'type': 'Fire', 'power': 52}] | rows checked: 1003
Index lookup on cards.name
  found [{'name': 'Charmander', 'type': 'Fire', 'power': 52}] | rows checked: 1
  found [{'name': 'Mew', 'type': 'Psychic', 'power': 100}] | rows checked: 1
  found [] | rows checked: 0
```
<!-- tutorial:output:end -->

Same answer both times, but the scan read 1003 rows to find Charmander and
the index read 1. Mew was added after the index was built and was still
found in one step, because `insert` filed it in the index on the way in.
And looking for Mewtwo, who isn't in the binder, checked no rows at all.

## Make It Better

Your table works, but it has some gaps. It forgets everything when the
program ends, it only speeds up `=` searches, and you have to write Python
instead of SQL. PyDB shows one way to fill each gap:

- Keep the data after the program stops. Write each table to a file and
  read it back next time, using a temporary file and a rename so a power
  cut can't leave half a file. See [the storage engine](concepts/storage-engine.md).
- Search for ranges as well as exact values. A dictionary can't answer
  "every name from A to M", but a sorted index can. PyDB's indexes are
  B-trees, which stay sorted and balanced as you add and remove keys. See
  [indexes](concepts/indexes.md).
- Let the database choose the route itself. PyDB's planner looks at the
  WHERE clause and picks an index lookup or a full table scan for you, and
  `EXPLAIN` shows its choice. See [the query planner](concepts/query-planner.md).
- Type SQL instead of Python. Turn `SELECT name FROM cards WHERE power > 50`
  into a query object by splitting it into tokens and then parsing them.
  See [the SQL parser](concepts/sql-parser.md).
- Update and delete rows. PyDB's tables do both, and never reuse a row ID,
  even after a delete. See [tables](concepts/tables.md).

Or install PyDB and compare it with yours: `pip install fromscratch-pydb`.

<!-- series:next-tutorial:start -->
## What's Next

Want to go deeper? The [PyDB docs](index.md) explain every idea from this tutorial in more detail and show what the full project can do.

Next tutorial: [PyKV](https://robcox2910.github.io/pykv/tutorial/): you'll build a key-value store that writes every change to a log, so it remembers everything after a restart.

Or pick any other tutorial from the [Build It Yourself](https://robcox2910.github.io/tutorials/) page. Each one stands on its own, so you can start wherever you like.
<!-- series:next-tutorial:end -->
