---
name: review-changes
description: Reviews a diff or pull request in sisa-messaging-rs, code and docs alike, against CI's checks, the design rules, the settled decisions and the docs conventions, and reports findings by severity. Use when asked to review, evaluate or check a change, a branch, a PR or a docs page, even if the word "review" isn't used.
---

# Review changes

Review what changed, not the whole crate, unless asked to review the whole repository (below).
Report findings; don't push fixes unless asked.

## Workflow

- [ ] Get the diff: the PR's diff, or `git diff main...HEAD` on a branch.
- [ ] Run the checks in [CONTRIBUTING.md](../../../CONTRIBUTING.md#build-and-check). Note each
      failure with its first error.
- [ ] Check the diff against the
      [rules](../../../docs/architecture.md#rules-that-hold-the-design-together), the
      [decisions](../../../docs/adr/README.md) and the
      [hard rules](../../../AGENTS.md#hard-rules) in AGENTS.md. The ones most often broken:
<!-- own: rules -->
  - a delivery is acked only after its handler's work is committed, never on an error path;
  - an outbox row is written on the caller's connection, never on one of the outbox's own;
  - no transaction is held across a transport call;
  - only the clock module reads the wall clock;
  - no new dependency in a library crate, and no transport or database client in core.
<!-- end own -->
- [ ] Check what goes with the change: a test for each new behavior, doc comments on new public
      items, the crate's [spec](../../../docs/specs/README.md) when what it does changed, the page
      that lists a data format, a setting or a metric that changed
      ([docs index](../../../docs/README.md)), an [ADR](../../../docs/adr/README.md) for a choice
      that is hard to reverse, and `breaking` on the PR if any of what
      [Public API and breaking changes](../../../CONTRIBUTING.md#public-api-and-breaking-changes)
      lists changed.
- [ ] Check the docs in the diff: doc comments are short and plain with an example where it
      helps, and never link a Markdown file; `docs/` pages use Mermaid for diagrams and tables
      over long lists; every relative link and `#anchor` resolves.
- [ ] Check each commit subject and the PR title against
      [Commit messages](../../../CONTRIBUTING.md#commit-messages): the type matches the change
      (`feat` only for something users can do now, `!` for a breaking change).
- [ ] Look for bugs: a lock held across `.await`, arithmetic on a duration that can overflow, an
      error swallowed without a log, and the patterns past reviews found (below).
- [ ] Look for what only shows at scale or during an outage: a std lock or a long loop on an
      async thread, a second copy of something meant to run once, a queue or buffer with no bound,
      and how many log lines and metric points each call makes while its server is down.
<!-- own: look -->
- [ ] Look for what breaks a delivery: an ack before its work is committed, a message id made again
      on a retry instead of kept, a transaction held across a transport call, SQL that names a
      schema instead of leaving it to the `search_path`, and a claim without `SKIP LOCKED` or a
      limit.
<!-- end own -->

## Bugs past reviews found

Each was real and passed CI in one of the sisaio crate repositories. Look for the same shape
anywhere in a change.

- A flag released before a final recheck, with no ordering that makes the other side's writes
  visible. Pair the swaps with `AcqRel` and recheck after releasing.
- A last-owner check (`Arc::strong_count`) made outside the lock that hands out clones.
- A time read before waiting for a lock, then compared with what was written during the wait.
- Callers that wait on a shared operation and take its success for granted. Hand them its error,
  and let them redo it if its owner was cancelled.
- A future dropped halfway (a caller's timeout, a `select!`) that leaves shared state behind: a
  claim, a held lock, an open transaction, a shutdown.
- A watermark that vouches for a run of finished items while an earlier one is still running.
- A batch pulled from a server ahead of the work: its last items time out while they wait, and
  the server hands them to somebody else.
- A log line on a helper another path also calls, or one per failed call, which floods the logs in
  an outage.
- A test against a container that started but wasn't ready yet: wait for the server's own "ready"
  line.
- A test that can't fail: a wait for a value the test never set, or a sleep standing in for proof
  that something happened. Break the code the test guards and watch it fail.

## Whole-repository review

- [ ] Start from `main`'s head and note its commit. Read
      [Architecture](../../../docs/architecture.md) first: the guarantees, the failures and the
      [rules](../../../docs/architecture.md#rules-that-hold-the-design-together). Then each crate.
- [ ] For each invariant below, check a test still guards it: break the code and see it fail.
      An invariant the docs promise with no test is a finding. Name the test in the table once
      it exists.
- [ ] Measure before calling something slow, in alternating rounds of the old and the new code;
      for a change under 5%, compare callgrind instruction counts instead.
- [ ] Write the findings as one document: severity, evidence, and the fix grouped into proposed
      PRs, each needing its own issue.

<!-- own: invariants -->
| Invariant | Test |
| --- | --- |
| A `publish` that returns `Ok` is in the broker | `a_publish_while_the_server_is_down_errors`, `reports_a_publish_the_broker_didnt_confirm` |
| An outbox publish is sent after its transaction commits; a rolled-back one never is | `the_dispatcher_publishes_committed_rows_in_id_order_and_marks_them_dispatched`, `a_rolled_back_transaction_leaves_nothing_and_publishes_nothing` |
| A row that can't be sent is kept as `failed` | `a_row_fails_after_its_last_attempt_and_goes_out_once_set_back_to_pending` |
| Two dispatchers never publish one row | `two_dispatchers_never_publish_the_same_row`, `concurrent_claims_never_take_the_same_row` |
| A delivery that isn't acked comes again | `an_unsettled_message_comes_again_after_the_ack_wait` |
| A handler's error rolls back its receipt and its writes | `a_handler_error_rolls_back_the_receipt_with_the_business_writes` |
| With the inbox, a redelivered message doesn't run its handler again | `a_redelivered_message_is_acked_without_running_the_handler_even_days_later` |
| Data that doesn't decode goes to the error destination | `a_message_that_isnt_an_envelope_goes_to_the_error_subject` |
| An outbox partition with pending or failed rows never expires | `a_partition_with_pending_or_failed_outbox_rows_survives_its_retention` |
| The headers and the tables keep their formats | `publish_writes_the_cloudevents_headers_and_the_data`, `the_migrations_create_both_tables_in_the_search_path_schema` |
<!-- end own -->

## Gotchas

- `cargo +<rust-version> check` can fail where stable passes. Read the exit code, not a piped tail.
<!-- own: gotchas -->
- Not bugs, by design: a message handled twice without the inbox (at least once is the promise);
  an outbox row published twice after a dispatcher crash (same message id, so the broker or the
  inbox drops it); messages out of order across dispatchers.
<!-- end own -->

## Report

```markdown
**Blocking**
- `crates/core/src/settings.rs:120`: what is wrong. Fix: what would fix it.

**Not blocking**
- `file:line`: what is wrong. Fix: what would fix it.

Checks: all passed, or the failing check and its first error.
```

If nothing blocks, say so in one line instead of the Blocking section.
