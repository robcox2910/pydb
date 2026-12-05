---
title: "The PyDB REPL: a prompt for typing SQL"
description: "How the pydb command gives you an interactive prompt (a REPL) for typing SQL, with dot commands and tables saved to a folder."
---

# REPL

## Your Own Database Prompt

A **REPL** stands for **Read-Eval-Print Loop**. It's an interactive
prompt where you type commands and see results immediately -- just like
the Python `>>>` prompt, but for SQL.

```
pydb> SELECT * FROM cards
┌────────────┬──────────┬───────┐
│ name       │ type     │ power │
├────────────┼──────────┼───────┤
│ Pikachu    │ Electric │    55 │
│ Charmander │ Fire     │    52 │
│ Squirtle   │ Water    │    48 │
└────────────┴──────────┴───────┘
3 rows returned
pydb> SELECT name FROM cards WHERE power > 50 ORDER BY name
┌────────────┐
│ name       │
├────────────┤
│ Charmander │
│ Pikachu    │
└────────────┘
2 rows returned
pydb> .quit
All tables saved. Goodbye!
```

## How to Use It

```bash
# Start the REPL with a database folder called my_database
pydb my_database

# With no name, it uses a folder called pydb_data
pydb
```

If you installed PyDB with `pip install fromscratch-pydb`, the `pydb`
command is ready to use. Working in a copy of the project with
[uv](https://docs.astral.sh/uv/getting-started/installation/), type
`uv run pydb` instead. Either way, the tables are loaded from the folder
when the REPL starts and saved back to it when you leave.

## Special Commands

Besides SQL, the REPL understands a few **dot commands**:

| Command | What it does |
|---------|-------------|
| `.quit` or `.exit` | Save everything and leave the REPL |
| `.tables` | List all tables |
| `.schema <table>` | Show a table's column definitions |
| `.save` | Save all tables to disk |
| `.help` | Show available commands |

## What We Test

- Dot commands return the correct output (`.tables`, `.schema`, `.help`).
- `.quit`, `.exit` and Ctrl-D save every table before the REPL stops, so
  nothing you typed is lost.
- SQL queries are parsed, executed, and formatted as pretty tables.
- Invalid SQL shows a clear parse error.
- Querying a missing table shows a clear query error.
- Empty results display a helpful "(empty result set)" message.

## How It Works

The REPL is just a loop:

1. **Read** -- show the `pydb>` prompt and wait for input.
2. **Eval** -- parse the SQL and execute it against the database.
3. **Print** -- format the results as a nice table.
4. **Loop** -- go back to step 1.

That's it! The REPL ties together everything we've built: the SQL
parser, the query executor, the database, and the storage engine.

## What's Next

The REPL is the front door to your database. Next, head to
[CSV Import/Export](csv.md) to swap data with spreadsheets.
