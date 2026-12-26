# ADR-0012: Reserve the first level _error on NATS and Iggy

- Status: **Proposed**
- Date: 2026-12-26
- Deciders: Sang Au

## Context

The type `_error.v1` and the error destination of endpoint `v1` share a subject on NATS and
a topic on Iggy. A failed delivery can feed its error copy straight back to its handler.

## Decision

Reserve the first level `_error` for error destinations on both transports. Reject normal
publishes and subscriptions using it. Keep the wire names of existing error destinations.

## Consequences

Applications using that level for normal messages must drain and rename them before upgrading.
A JetStream subscription update discards filters that match error routes, including wildcards
that overlap them. Error copies still carry the original type.

## Alternatives considered

- Changing error destination names would require moving every existing error consumer.
- A global type restriction would affect Redis, whose separator already keeps the routes apart.
