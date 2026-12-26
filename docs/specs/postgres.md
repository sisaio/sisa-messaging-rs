# Crate: sisa-messaging-postgres

Status: **Implemented** in 0.1.0 · Published: yes · Label: `area:postgres` · Commit scope: `postgres`

## Purpose

The three stores on PostgreSQL, through sqlx: the row writes, the claim, the receipt, the
partition DDL and the advisory lock. Only SQL: when to claim, how long a lease is, the backoff
and when to create or expire a partition are the [runtime's](runtime.md#behaviour). The tables
come from the migrations in [`crates/postgres/migrations`](../../crates/postgres/migrations), which the
application runs: with sqlx-cli, with psql, or from Rust with `migrator()` (feature `migrate`,
[ADR-0010](../adr/0010-migrations-also-ship-as-a-rust-migrator.md)), which records the same
versions and checksums as sqlx-cli.

When upgrading a shared schema, [stage the status migration](../formats.md#outbox-status-upgrade)
so older maintenance workers cannot expire unsent rows.

## Public contract

Main types: `PostgresOutbox`, `PostgresInbox` and `PostgresPartitions`, which implement core's
[store contracts](core.md#stores): `OutboxStore`, `InboxStore` and `PartitionStore`. With the
`migrate` feature, `migrator()` returns the migrations as a sqlx `Migrator`.
`PostgresPartitions::outbox(pool)` names the table a maintenance worker keeps.

## Behaviour

The outbox orders by `id` instead of a sequence column: a UUID version 7 starts with its
millisecond, and one process makes them in order inside a millisecond. Rows from two instances in
the same millisecond may swap, which the guarantees already allow.

An outbox write is one `INSERT ... VALUES` for up to 1,000 envelopes, so a transaction that
publishes several events pays one round trip.

The store validates each claimed row separately. If `attributes` is not a JSON object of strings
or the envelope is invalid, it marks that row failed and returns the valid rows in the batch.

A claim is one statement. The partial index holds only pending rows, so old partitions cost the
claim next to nothing. `RETURNING` has no order of its own, so the outer query sorts the claimed
rows:

```sql
WITH claimed AS (
    UPDATE outbox_messages
    SET available_at = now() + $2
    WHERE (created_at, id) IN (
        SELECT created_at, id FROM outbox_messages
        WHERE status = 'pending' AND available_at <= now()
        ORDER BY id
        LIMIT $1
        FOR UPDATE SKIP LOCKED
    )
    RETURNING *
)
SELECT * FROM claimed ORDER BY id;
```

The [outbox table](../formats.md#postgresql-tables) has no check on `status`
([ADR-0011](../adr/0011-no-check-on-the-outbox-status.md)). Only a `pending` row is claimed, and a row
with any status but `pending` and `dispatched` counts as failed, so a value mistyped in a retry by
hand is not sent, but its partition never expires and the maintenance worker warns about it.

A receipt is `INSERT ... ON CONFLICT DO NOTHING`; no row inserted means a duplicate.

Creating a partition waits up to one second per lock. A blocked creation reports an error,
leaves the connection's timeout unchanged and can be retried on the next maintenance pass.

The partition store runs the DDL the runtime's maintenance worker asks for, one instance at a
time through a session advisory lock on the table:
[Partitions and retention](runtime.md#partitions-and-retention). The lock is held on a connection
of its own, opened with the pool's settings but outside it, so a pass's queries never wait for a
connection the lock is holding, however small the pool.

Expiry detaches the partition inside a transaction. While the tables are locked, the store
checks the outbox partition again for any row whose status differs from `dispatched`. If a
writer committed such a row since the count, expiry rolls back and reports an error. Drop mode
drops the detached table in the same transaction only after this check passes.

## Guarantees and limits

The library's guarantees are in [Architecture](../architecture.md#guarantees-and-limits). The
SQL never names a schema: the connection's `search_path` picks it. No code deletes outbox or
inbox rows; data leaves only by expiring a partition
([ADR-0003](../adr/0003-rows-leave-by-partition.md)).

For retention the store filters out dispatched rows and counts pending and total unsent rows.
The difference counts all failures, including unknown statuses. A partial index
on `status` where `status <> 'dispatched'` can help installations that often recheck large old
partitions. The migrations leave it out because every pending insert would update it, even
when retention is off.

## Errors

The stores return core's [`StoreError`](core.md#errors) and have no error type of their own.

## Formats

[PostgreSQL tables](../formats.md#postgresql-tables): the tables, the constraint and index
names, and how to run the migrations.
