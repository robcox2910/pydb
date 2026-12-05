---
title: "Build your own SQL database in Python"
description: "A relational database built from scratch in Python: SQL parsing, tables, B-tree indexes, a query planner, transactions and a write-ahead log."
---

# PyDB: Build your own SQL database in Python

Think of a binder of trading cards: every card follows the same template,
and you can flip through to find the ones you want. PyDB is a small
relational database that keeps data the same way, as rows in tables, and
lets you ask for it in SQL, the language almost every database speaks.

## What You'll Learn

- How data is stored, from Python dictionaries in memory to files on disk
- How queries work: how the database finds the rows you asked for, and how
  an index makes that fast
- How SQL text is turned into instructions the database can carry out
- How transactions keep a group of changes all-or-nothing
- How a journal keeps your data safe when the power goes out mid-write

## Where to Start

1. Build one yourself first: the [step-by-step tutorial](tutorial.md) has
   you write a tiny table with a WHERE filter and an index, in about 75
   lines of plain Python.
2. Then read [Records](concepts/records.md), the first concept page, to see
   how PyDB does it.
3. Follow the menu in order. Each page ends with a "What's Next" link to
   the next one.

## Install

You need Python 3.14 or newer. Install PyDB with pip, Python's package
installer:

```bash
pip install fromscratch-pydb
```

Then start the PyDB prompt (a [REPL](concepts/repl.md)) with a folder
name, and type some SQL:

```bash
pydb my_database
```

```
Welcome to PyDB! Type .help for help, .quit to exit.

pydb> CREATE TABLE cards (name TEXT, power INTEGER)
┌───────────────────────┐
│ result                │
├───────────────────────┤
│ Table 'cards' created │
└───────────────────────┘
1 row returned
pydb> INSERT INTO cards (name, power) VALUES ('Pikachu', 55)
┌────────────────┐
│ result         │
├────────────────┤
│ 1 row inserted │
└────────────────┘
1 row returned
pydb> SELECT name FROM cards WHERE power > 50
┌─────────┐
│ name    │
├─────────┤
│ Pikachu │
└─────────┘
1 row returned
pydb> .quit
All tables saved. Goodbye!
```

Your table is saved in the `my_database` folder, ready for next time.

Or get the whole series at once with `pip install fromscratch-pystack`. To
read the code or run the tests, clone it from
[GitHub](https://github.com/robcox2910/pydb) and install
[uv](https://docs.astral.sh/uv/getting-started/installation/), a tool that
installs and runs Python projects.

## What Is a Database?

Imagine you have a **notebook full of trading cards**. Each page lists one card:
its name, its rarity, how many copies you own, and what you'd trade it for.

That notebook *is* a database.

A **database** is just an organised collection of information. Your phone's
contacts app is a database. The high-score table in a video game is a database.
The register your teacher uses to take attendance -- database.

But wait -- couldn't you keep all that in a plain text file? Sure, the same way
you *could* pile every book you own on the floor. You'd eventually find the one
you want, but it would take ages. A database is the bookshelf: it keeps things
tidy so you can find, add, change, and remove information quickly and reliably.

## The Big Picture

Here's the journey we'll take, layer by layer:

```
You  →  SQL  →  Query Engine  →  Table  →  Storage Engine  →  Disk
         ↑          ↑               ↑            ↑
       Parser    Planner         Schema       Pages & Files
```

Don't worry if that looks complicated -- we'll build one piece at a time,
starting with the simplest possible thing: a **record**.

## Our Building Blocks

| Concept | Real-World Analogy | What It Does |
|---------|-------------------|--------------|
| [**Record**](concepts/records.md) | One trading card | A single row of data |
| [**Schema**](concepts/schema.md) | The card template | Defines what columns exist and their types |
| [**Table**](concepts/tables.md) | A binder of cards | Holds many records, all following the same schema |
| [**Data Types**](concepts/schema.md) | "name is text, count is a number" | Rules about what kind of value each column holds |
| [**Storage Engine**](concepts/storage-engine.md) | Writing the binder to a notebook | Saves tables to disk so they survive a restart |
| [**Index**](concepts/indexes.md) | The card catalog at a library | Makes finding specific records lightning-fast |
| [**Query Engine**](concepts/query-engine.md) | Asking the librarian | Understands requests like "find all rare cards" |
| [**SQL Parser**](concepts/sql-parser.md) | Translating English to librarian-speak | Turns SQL text into instructions the engine understands |
| [**Transactions**](concepts/transactions.md) | The "no take-backs" rule | Groups of changes that either all happen or none do |
| [**Outbox**](concepts/outbox.md) | All-or-nothing shopping | Saves a change and a message to send, together or not at all |
| [**Dates and Times**](concepts/dates-and-times.md) | Calendars and one shared clock | `DATE` and `TIMESTAMP` columns, stored in UTC |
| [**NULL**](concepts/null.md) | An empty box with a question mark | A value that is unknown -- not zero, not blank |
| [**Journal**](concepts/journal.md) | A diary you write in *before* you act | Makes every commit survive a crash |
| [**Checkpoint**](concepts/checkpoints.md) | Tidying the diary into a photo album | Keeps the journal short |
| [**Lock**](concepts/locks-and-threads.md) | One pen, many writers | Lets threads and programs take turns safely |

## Learning Path: Durable Databases

Once you've met [Transactions](concepts/transactions.md) and the
[Write-Ahead Log](concepts/wal.md), this path shows how PyDB keeps your
data safe when the power goes out -- the kind of database a job scheduler
can trust. Read the pages in order:

1. [Dates and Times](concepts/dates-and-times.md) -- calendars, clocks, and
   why every timestamp is stored in UTC.
2. [NULL](concepts/null.md) -- the empty box with a question mark: a run
   that hasn't ended yet has no end time.
3. [The Journal](concepts/journal.md) -- the diary you write in *before* you
   do something: `Database(path, journal=True)`.
4. [Crash Recovery](concepts/crash-recovery.md) -- waking up and reading
   yesterday's diary.
5. [Checkpoints](concepts/checkpoints.md) -- tidying the diary into the
   photo album.
6. [Torn Writes](concepts/torn-writes.md) -- a half-written diary line, and
   the checksum that spots it.
7. [Locks and Threads](concepts/locks-and-threads.md) -- one pen, many
   writers, taking turns.
8. [The Outbox](concepts/outbox.md) -- all-or-nothing shopping: saving a
   change and a message to send, together or not at all.

Then try the examples. They live in the project's code, so you need your
own copy from [GitHub](https://github.com/robcox2910/pydb) and
[uv](https://docs.astral.sh/uv/getting-started/installation/) (a tool that
installs and runs Python projects). Run them from the project folder:

```bash
uv run python examples/crash_and_recover.py   # pull the plug, then recover
uv run python examples/run_dates.py           # DATE and TIMESTAMP queries
```

This project is part of the [From scratch in Python](https://robcox2910.github.io/) series.
