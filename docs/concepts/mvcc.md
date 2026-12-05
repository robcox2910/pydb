---
title: "MVCC: multi-version concurrency control explained"
description: "How MVCC keeps timestamped versions of each row so readers and writers don't block each other, with working Python code."
---

# MVCC (Multi-Version Concurrency Control)

## Timestamped Cards

Imagine every trading card has a tiny timestamp: "created at version 3"
and "deleted at version 7." When you start browsing the binder at
version 5, you only see cards created at version 5 or earlier that
haven't been deleted yet. Your friend, browsing at version 8, sees a
different set of cards -- including ones added after you started.

That's **MVCC**: each reader gets a consistent **snapshot** of the
data based on when they started reading, even if someone else is
writing at the same time.

## Why It Matters

Without MVCC, two people using the database at the same time can
see inconsistent data -- like seeing half of a trade (Pikachu removed
but Charmander not yet added). MVCC prevents this by giving each
reader their own frozen-in-time view.

## How It Works

Each row has two version numbers:

| Field | Meaning |
|-------|---------|
| `created_at` | The version (transaction) that created this row |
| `deleted_at` | The version that deleted this row (None if active) |

A row is **visible** at version V if:
- `created_at <= V` (the row existed when you started), AND
- `deleted_at is None` or `deleted_at > V` (it hadn't been deleted yet)

## Try It

`pydb.mvcc` is a small teaching module that works on its own, apart from
the `Database`. Each call to `begin_version()` starts a new version
number, and `read(version)` shows what a reader at that version can see.

```python
from pydb.mvcc import MVCCStore

store = MVCCStore()

v1 = store.begin_version()                       # version 1
pikachu = store.insert({"name": "Pikachu"}, version=v1)

v2 = store.begin_version()                       # version 2
store.insert({"name": "Eevee"}, version=v2)

v3 = store.begin_version()                       # version 3
store.delete(pikachu, version=v3)

for version in (1, 2, 3):
    names = [row.data["name"] for row in store.read(version)]
    print(f"reading at version {version}: {names}")

# Nobody is reading before version 3 any more, so Pikachu's old row can go.
print("vacuumed:", store.vacuum(oldest_active_version=3))
```

Output:

```
reading at version 1: ['Pikachu']
reading at version 2: ['Pikachu', 'Eevee']
reading at version 3: ['Eevee']
vacuumed: 1
```

A reader at version 2 still sees Pikachu, even though Pikachu was deleted
later, at version 3.

## Vacuum: Cleaning Up Old Versions

Over time, deleted rows pile up. **Vacuum** removes old versions that
no active reader can ever see -- like throwing away sticky notes once
everyone has finished looking at the binder.

```python
store.vacuum(oldest_active_version=5)
# Removes rows deleted at or before version 5, and says how many went
```

## What We Test

- Inserted rows are visible at their creation version.
- Rows are not visible before they were created.
- Deleted rows are not visible at or after the deletion version.
- Snapshot isolation: two versions see different data.
- Vacuum removes old deleted rows.
- Vacuum preserves rows still visible to active readers.

## What's Next

You've reached the end of the main PyDB concepts: tables, schemas,
indexes, SQL parsing, joins, aggregations, transactions, and more.

Next, the Durable Databases path shows how PyDB keeps your data safe when
the power goes out. It starts with [Dates and Times](dates-and-times.md).

You can also head to [PyStack](https://robcox2910.github.io/pystack/) to see how
PyDB connects with PyOS and Pebble in one unified platform.
