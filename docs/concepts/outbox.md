---
title: "The outbox pattern: a change and a message together"
description: "How the outbox pattern saves a database change and a message to send in one transaction, so neither happens without the other."
---

# The Outbox Pattern

## All-or-Nothing Shopping

Imagine you're at a shop buying a toy. Two things need to happen:

1. **Pay** -- the cashier takes your money (database update)
2. **Receipt** -- they print you a receipt (send a message)

What if the cashier takes your money but the receipt printer jams?
You paid but have no proof! Or what if the receipt prints but the
payment didn't go through? The shop thinks you paid but you didn't!

The **outbox pattern** solves this by doing BOTH in one action:

1. Save the payment AND the receipt message **together** in the
   database (one transaction -- either both happen or neither does)
2. Later, a separate process reads the receipt messages from the
   database and actually sends them to the message queue

If anything fails in step 1, everything is rolled back. The receipt
message is never sent because it was never saved. Clean and safe.

## How It Works

```
Step 1: Inside one database transaction
┌─────────────────────────────────────────┐
│  UPDATE accounts SET balance = balance - 10  │
│  INSERT INTO outbox (message) VALUES (...)    │
│  COMMIT                                       │
└─────────────────────────────────────────┘
   ↑ Both succeed or both fail -- guaranteed!

Step 2: The "relay" reads from the outbox
┌─────────────────────────────────────────┐
│  Read unsent messages from outbox table       │
│  Send each one to the message queue           │
│  Mark as sent                                 │
└─────────────────────────────────────────┘
```

## Why Not Just Do Both Separately?

Because computers can crash at any moment:

```
❌ BAD: Do two things separately
   1. Save to database  ← succeeds
   2. Send to queue     ← CRASH! Message lost!

✅ GOOD: Outbox pattern
   1. Save data + message in ONE transaction ← all or nothing
   2. Relay sends message later ← safe to retry
```

## The Outbox in PyDB

`pydb.outbox` is a teaching module you drive yourself. `Outbox(db)` adds
an `outbox` table to your database. `execute()` runs your SQL and saves
the message in one transaction. `relay()` later hands each unsent message
to a function you give it (in a real system, one that puts the message on
a queue such as [PyMQ](https://robcox2910.github.io/pymq/)) and marks it
as sent.

```python
import tempfile
from pathlib import Path

from pydb.database import Database
from pydb.executor import execute
from pydb.outbox import Outbox
from pydb.sql_parser import parse_sql

with tempfile.TemporaryDirectory() as tmp:
    db = Database(Path(tmp) / "shop")
    execute(parse_sql("CREATE TABLE accounts (name TEXT, balance INTEGER)"), db)
    execute(parse_sql("INSERT INTO accounts VALUES ('Alice', 50)"), db)

    outbox = Outbox(db)

    # The update and the message are saved together: all or nothing.
    outbox.execute(
        sql="UPDATE accounts SET balance = 40 WHERE name = 'Alice'",
        message={"queue": "receipts", "body": "Alice paid 10 pounds"},
    )

    # Later, the relay hands each unsent message to a "send" function.
    def send(queue: str, body: str) -> None:
        print(f"sent to {queue}: {body}")

    print("relayed:", outbox.relay(send))
    print("relayed again:", outbox.relay(send))  # nothing left to send
```

Output:

```
sent to receipts: Alice paid 10 pounds
relayed: 1
relayed again: 0
```

The second relay sends nothing, because the message is already marked as
sent. If the send function raises an error, that message stays unsent and
the next relay tries it again.

(PyDB's SQL can't do sums inside `SET` yet, so the example writes the new
balance, 40, instead of `balance - 10`.)

## What We Test

- Data and message are saved together in one transaction.
- If the SQL fails, the message is NOT saved.
- If the message is invalid, the SQL is NOT committed.
- The relay sends unsent messages to the queue.
- Sent messages are marked so they aren't sent twice.
- The relay is safe to run multiple times (idempotent).

## What's Next

You'll find this pattern in many apps that need a database and a
message queue to agree with each other. To see the queue side, visit the
[PyMQ docs](https://robcox2910.github.io/pymq/).

That's the last concept page. Go back to the [home page](../index.md) for
the full list, or try the [tutorial](../tutorial.md) if you haven't built
your own tiny table yet. To see how PyDB is tested, read
[Property Testing](../property-testing.md).
