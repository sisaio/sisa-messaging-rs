# ADR-0011: The outbox status has no check constraint

- Status: **Proposed**
- Date: 2026-12-23
- Deciders: Sang Au

## Context

- `ck_outbox_messages_status` listed the three values of `status`. The library writes them as literals in its own SQL, so for its own writes the constraint never caught anything.
- A new status would need a table change deployed before the code that writes it.
- One write is by hand: a person sets a `failed` row back to `pending` to send it again. There the constraint refused a mistyped value.

## Decision

- A new migration drops the constraint. The published migration stays as it is, because its checksum is recorded where it ran.
- The maintenance worker counts a row with any status but `pending` and `dispatched` as failed. Its partition never expires, and the worker warns about it.

## Consequences

- A new status needs no table change.
- A mistyped retry is no longer refused at once. The row is not sent and not lost: it stays in its partition, and the worker warns once the partition is past its retention.
- An application whose own code writes `status` must check the value itself.

## Alternatives considered

- **Keep the constraint:** it guards one manual step, at the cost of an ordered deploy for every new status.
- **A PostgreSQL enum type:** the same ordered deploy, and a value can't be removed.
