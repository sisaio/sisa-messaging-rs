//! The dispatcher: the worker that publishes committed outbox rows to the broker.

use std::sync::Arc;
use std::time::Duration;

use sisa_messaging_core::{OutboxRecord, OutboxStore, StoreError, TransportPublisher};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::RetryPolicy;

/// How the dispatcher publishes the outbox of a bus.
///
/// Every [`poll_interval`](DispatchSettings::poll_interval), it claims up to
/// [`batch_size`](DispatchSettings::batch_size) due rows for a
/// [`lease`](DispatchSettings::lease), publishes them in id order, waiting for the broker each
/// time, and marks them dispatched. A full batch is followed by the next one at once. A failed
/// publish puts its row back as [`retry`](DispatchSettings::retry) says, and after the last
/// attempt marks it failed; it also ends the round, and the rows after it come back once their
/// lease runs out.
///
/// ```
/// use std::time::Duration;
///
/// use sisa_messaging_runtime::DispatchSettings;
///
/// let mut settings = DispatchSettings::default();
/// settings.poll_interval = Duration::from_millis(200);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct DispatchSettings {
    /// How long the dispatcher waits after a round that found fewer rows than a batch: one
    /// second by default. This, the batch size and the lease must not be zero, or the bus
    /// doesn't start.
    pub poll_interval: Duration,
    /// How many rows one claim takes at most: 100 by default.
    pub batch_size: usize,
    /// How long a claimed row stays with its dispatcher: thirty seconds by default. A row that
    /// isn't marked by then, because its dispatcher stopped, is claimed again and published
    /// again with the same id; the dispatcher publishes no row of a batch whose lease ran out.
    pub lease: Duration,
    /// How many publishes a row gets, and how long a failed one waits: 10 attempts, one second
    /// apart at first and at most a minute apart, by default. A publish still waiting when the
    /// lease ends counts as one attempt and gets no additional delay. The broker may have
    /// stored it, so a retry keeps the message id.
    pub retry: RetryPolicy,
}

// Rounds a second apart, 100 rows each, leased for thirty seconds, retried for about five minutes.
impl DispatchSettings {
    // Why these settings can't run: a zero would claim nothing, or claim rows it can't publish,
    // or poll the database without a pause.
    pub(crate) fn invalid(&self) -> Option<&'static str> {
        if self.batch_size == 0 {
            Some("`batch_size` is 0")
        } else if self.lease.is_zero() {
            Some("`lease` is 0")
        } else if self.poll_interval.is_zero() {
            Some("`poll_interval` is 0")
        } else {
            None
        }
    }
}

impl Default for DispatchSettings {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(1),
            batch_size: 100,
            lease: Duration::from_secs(30),
            retry: RetryPolicy {
                attempts: 10,
                ..RetryPolicy::default()
            },
        }
    }
}

// Whether the bus asked its workers to stop: a shutdown, or its last clone dropped.
fn stopping(stop: &watch::Receiver<()>) -> bool {
    stop.has_changed().unwrap_or(true)
}

// The store's answer, waited for as long as the lease lasts. A database that dies without a word, or
// whose link is cut, leaves its connections open here: no answer comes, and no error either. The
// next round takes another connection.
async fn answer<T>(
    settings: &DispatchSettings,
    call: impl Future<Output = Result<T, StoreError>>,
) -> Result<T, StoreError> {
    match tokio::time::timeout(settings.lease, call).await {
        Ok(answer) => answer,
        Err(elapsed) => Err(StoreError::Database {
            context: "the database didn't answer",
            source: Box::new(elapsed),
        }),
    }
}

// After a failed publish: back with a later due time, or failed after the last attempt.
async fn put_back<Store: OutboxStore>(
    store: &Store,
    settings: &DispatchSettings,
    record: &OutboxRecord,
    error: &str,
    timed_out: bool,
) {
    let attempt = record.attempts.saturating_add(1);
    let id = record.envelope.id;
    let marked = if settings.retry.is_last(attempt) {
        tracing::error!(%id, attempt, timed_out, error, "last outbox attempt was not confirmed");
        answer(settings, store.mark_failed(record, error)).await
    } else {
        tracing::warn!(%id, attempt, timed_out, error, "outbox attempt was not confirmed");
        // A timeout has already waited out the lease. Another delay would put the
        // untouched rows of this batch ahead of the first one.
        let delay = if timed_out {
            Duration::ZERO
        } else {
            settings.retry.delay(attempt)
        };
        answer(settings, store.mark_retry(record, error, delay)).await
    };
    if let Err(mark_error) = marked {
        tracing::warn!(%id, error = %mark_error, "could not mark an outbox row; it comes back after its lease");
    }
}

// One round: claim, publish in id order, mark. True when it published a full batch, so more
// rows may be due.
async fn round<Store, Transport>(
    store: &Store,
    transport: &Transport,
    settings: &DispatchSettings,
    stop: &watch::Receiver<()>,
) -> bool
where
    Store: OutboxStore,
    Transport: TransportPublisher,
{
    // Measured from before the claim, so the lease runs out here no later than in the database.
    let claimed_at = Instant::now();
    let claim = store.claim(settings.batch_size, settings.lease);
    let records = match answer(settings, claim).await {
        Ok(records) => records,
        Err(error) => {
            tracing::warn!(%error, "could not claim outbox rows");
            return false;
        }
    };

    // The lease runs out here before it does in the database, so a publish still waiting then is
    // given up: another dispatcher may hold the row by now.
    let deadline = claimed_at + settings.lease;
    let mut published = Vec::with_capacity(records.len());
    for record in &records {
        // Past the lease another dispatcher may hold the rest, and on a stop they wait for
        // theirs to run out.
        if stopping(stop) || claimed_at.elapsed() >= settings.lease {
            break;
        }
        match tokio::time::timeout_at(deadline, transport.publish(&record.envelope)).await {
            Ok(Ok(())) => published.push(record.clone()),
            // The rest wait for their lease, so they go out after this one, in order, and an
            // outage costs one attempt a round rather than one for every row of the batch.
            Ok(Err(error)) => {
                put_back(store, settings, record, &error.to_string(), false).await;
                break;
            }
            Err(_elapsed) => {
                put_back(
                    store,
                    settings,
                    record,
                    "publish timed out before broker confirmation",
                    true,
                )
                .await;
                break;
            }
        }
    }

    if !published.is_empty()
        && let Err(error) = answer(settings, store.mark_dispatched(&published)).await
    {
        tracing::warn!(%error, rows = published.len(), "could not mark outbox rows dispatched; they are published again after their lease");
    }
    published.len() == settings.batch_size
}

/// Runs rounds until the bus stops.
pub(crate) async fn run<Store, Transport>(
    store: Arc<Store>,
    transport: Arc<Transport>,
    settings: DispatchSettings,
    mut stop: watch::Receiver<()>,
) where
    Store: OutboxStore,
    Transport: TransportPublisher,
{
    loop {
        if round(&*store, &*transport, &settings, &stop).await && !stopping(&stop) {
            continue;
        }
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            () = tokio::time::sleep(settings.poll_interval) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use sisa_messaging_core::{
        ContentType, Envelope, MessageId, MessageType, OutboxRecord, OutboxStore, Source,
        StoreError, Timestamp, TransportError, TransportPublisher,
    };
    use tokio::sync::watch;
    use tokio::time::Instant;

    use super::{DispatchSettings, round};

    struct Store(Mutex<Vec<OutboxRecord>>);

    impl OutboxStore for Store {
        type Connection = ();

        async fn insert(&self, _: &mut (), _: &[Envelope]) -> Result<(), StoreError> {
            unreachable!()
        }

        async fn claim(&self, _: usize, _: Duration) -> Result<Vec<OutboxRecord>, StoreError> {
            Ok(self.0.lock().unwrap().clone())
        }

        async fn mark_retry(
            &self,
            record: &OutboxRecord,
            error: &str,
            delay: Duration,
        ) -> Result<(), StoreError> {
            let mut rows = self.0.lock().unwrap();
            assert_eq!(&rows[0], record);
            assert!(error.contains("timed out"));
            assert!(delay.is_zero());
            rows[0].attempts += 1;
            Ok(())
        }

        async fn mark_failed(&self, record: &OutboxRecord, error: &str) -> Result<(), StoreError> {
            assert!(error.contains("timed out"));
            assert_eq!(&self.0.lock().unwrap().remove(0), record);
            Ok(())
        }

        async fn mark_dispatched(&self, records: &[OutboxRecord]) -> Result<(), StoreError> {
            assert_eq!(records, [self.0.lock().unwrap().remove(0)]);
            Ok(())
        }
    }

    struct Stalled {
        first: MessageId,
        sent: Mutex<Vec<MessageId>>,
    }

    impl TransportPublisher for Stalled {
        async fn publish(&self, envelope: &Envelope) -> Result<(), TransportError> {
            self.sent.lock().unwrap().push(envelope.id);
            if envelope.id == self.first {
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }

    fn row() -> OutboxRecord {
        let envelope = Envelope::new(
            MessageType::new("order.v1").unwrap(),
            Source::new("/orders").unwrap(),
            ContentType::new("application/json").unwrap(),
            bytes::Bytes::from_static(b"{}"),
        );
        OutboxRecord::new(envelope, Timestamp::now(), 0, Timestamp::now())
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_deadlines_exhaust_only_the_stalled_rows_attempts() {
        let rows = [row(), row()];
        let [first, second] = rows.each_ref().map(|record| record.envelope.id);
        let store = Store(Mutex::new(rows.into()));
        let transport = Stalled {
            first,
            sent: Mutex::default(),
        };
        let mut settings = DispatchSettings::default();
        settings.retry.attempts = 2;
        let (_stop, receiver) = watch::channel(());

        round(&store, &transport, &settings, &receiver).await;
        assert_eq!(store.0.lock().unwrap()[0].attempts, 1);
        round(&store, &transport, &settings, &receiver).await;
        assert_eq!(store.0.lock().unwrap()[0].attempts, 0);
        round(&store, &transport, &settings, &receiver).await;

        assert!(store.0.lock().unwrap().is_empty());
        assert_eq!(*transport.sent.lock().unwrap(), [first, first, second]);
    }

    // A database that takes every question and answers none, once it has given its rows.
    struct Silent(Vec<OutboxRecord>);

    impl OutboxStore for Silent {
        type Connection = ();

        async fn insert(&self, _: &mut (), _: &[Envelope]) -> Result<(), StoreError> {
            unreachable!()
        }

        async fn claim(&self, _: usize, _: Duration) -> Result<Vec<OutboxRecord>, StoreError> {
            if self.0.is_empty() {
                std::future::pending::<()>().await;
            }
            Ok(self.0.clone())
        }

        async fn mark_retry(
            &self,
            _: &OutboxRecord,
            _: &str,
            _: Duration,
        ) -> Result<(), StoreError> {
            std::future::pending().await
        }

        async fn mark_failed(&self, _: &OutboxRecord, _: &str) -> Result<(), StoreError> {
            std::future::pending().await
        }

        async fn mark_dispatched(&self, _: &[OutboxRecord]) -> Result<(), StoreError> {
            std::future::pending().await
        }
    }

    // Each step waits for the lease at most: the claim, a stalled publish, and each mark.
    #[tokio::test(start_paused = true)]
    async fn a_round_ends_when_the_database_never_answers() {
        let settings = DispatchSettings::default();
        let (_stop, receiver) = watch::channel(());
        let transport = Stalled {
            first: MessageId::new(),
            sent: Mutex::default(),
        };
        let started = Instant::now();

        round(&Silent(Vec::new()), &transport, &settings, &receiver).await;
        assert_eq!(started.elapsed(), settings.lease);

        round(&Silent(vec![row()]), &transport, &settings, &receiver).await;
        assert_eq!(started.elapsed(), settings.lease * 2);

        let stalled = row();
        let broker = Stalled {
            first: stalled.envelope.id,
            sent: Mutex::default(),
        };
        round(&Silent(vec![stalled]), &broker, &settings, &receiver).await;
        assert_eq!(started.elapsed(), settings.lease * 4);
    }
}
