# ADR-0011: A PostgreSQL outbox can wake its dispatcher with LISTEN and NOTIFY

- Status: **Proposed**
- Date: 2026-12-10
- Deciders: Sang Au

## Context

- The dispatcher claims due rows every `poll_interval`, one second by default, so a committed row
  waits up to a second, and an idle dispatcher still runs a claim every second.
- An application with an outbox per module runs one dispatcher per module. Measured on
  2026-12-10, with 12 module databases on PostgreSQL 18.7 and nothing happening, the 12 claims a
  second were the whole of the idle statement load (358 claims logged in 30 seconds), and
  PostgreSQL used 1 to 5% of one core. With the poll set to 30 seconds it used about 0.05%.
- A longer poll alone makes a row wait that much longer.
- PostgreSQL's `NOTIFY` is sent when the transaction commits, and never when it rolls back. It is
  sent once per transaction for the same channel and payload. A listener needs a session of its
  own (`LISTEN`), and a notice sent while it is disconnected is lost. A transaction that has sent
  `NOTIFY` takes a lock at its commit that serializes such commits across the cluster.

## Decision

- `OutboxStore` gets `written()`, which returns an optional stream with an item each time rows may
  have been committed, and one as soon as the store listens. The default is `None`, so other
  stores keep the poll.
- When a store gives a stream, the dispatcher runs a round at each item, folding the items
  already queued into one round, and otherwise waits `DispatchSettings::notified_poll_interval`
  (30 seconds by default) as a backstop. When the stream ends, it polls every `poll_interval` and
  asks for a new stream after each wait.
- `PostgresOutbox::notifying()` turns it on. Each write sends `pg_notify` on the channel
  `sisa_outbox:<schema>` (cut to 63 bytes) in the same statement as its `INSERT`, and
  `written()` listens on a connection of its own, which the pool doesn't count. The stream ends at
  the first error, such as a lost connection.
- `PostgresOutbox::new` stays as it is, without notices.

## Consequences

- A committed row goes out at once, instead of up to a poll later, and an idle dispatcher runs a
  claim every 30 seconds instead of every second.
- Each dispatcher holds one more connection to its database.
- A row whose notice is lost, such as one committed while the listener reconnects, or one written
  by a service that doesn't notify, waits up to `notified_poll_interval`.
- Commits that write the outbox serialize on PostgreSQL's notify lock. That only matters at
  thousands of such commits a second.
- `sisa-messaging-postgres` depends directly on `futures-util`, which core already brings in.

## Alternatives considered

- **Keep polling every second:** costs 12 claims a second for 12 modules, measured at 1 to 5% of a
  core while nothing happens.
- **A longer poll when a round finds nothing:** cheap, but a row committed then waits the longer
  poll.
- **Wake the dispatcher in-process:** the service that writes isn't the one that dispatches.
