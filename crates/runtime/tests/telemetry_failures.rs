//! A failed handling marks its span as an error and records the retry and the reject.
//! `capture` installs process-wide providers, so this is a binary of its own.

#![expect(
    clippy::unwrap_used,
    reason = "tests and their helpers unwrap: a failure should panic"
)]

#[path = "it/support.rs"]
#[allow(dead_code, reason = "the other tests use the rest of the helpers")]
mod support;

use sisa_messaging_core::Publisher;
use sisa_messaging_runtime::{Bus, InMemoryTransport, RetryPolicy};
use sisa_messaging_testing::eventually;
use sisa_telemetry::opentelemetry::KeyValue;
use sisa_telemetry::opentelemetry::trace::Status;
use sisa_telemetry::testing;

use support::{Billing, OrderPlaced};

#[tokio::test(start_paused = true)]
async fn a_failed_handling_is_an_error_and_counts_its_retry_and_reject() {
    let captured = testing::capture();
    let transport = InMemoryTransport::new();
    let billing = Billing::failing(u32::MAX);
    let mut policy = RetryPolicy::default();
    policy.attempts = 2;
    let mut bus = Bus::builder("/billing", transport.clone())
        .endpoint("billing", |endpoint| {
            billing.endpoint(endpoint).retry(policy)
        })
        .start()
        .await
        .unwrap();

    bus.publish(&OrderPlaced { id: 42 }).await.unwrap();
    eventually("the reject", async || {
        transport.errors("billing").len() == 1
    })
    .await;

    let handlings: Vec<_> = captured
        .spans()
        .into_iter()
        .filter(|span| span.name == "orders.order_placed.v1 process")
        .collect();
    assert_eq!(handlings.len(), 2);
    assert!(
        handlings
            .iter()
            .all(|span| matches!(span.status, Status::Error { .. }))
    );

    eventually("both outcomes", async || {
        captured
            .metric("messaging.process.duration")
            .is_some_and(|metric| metric.points.len() == 2)
    })
    .await;
    let mut outcomes: Vec<_> = captured
        .metric("messaging.process.duration")
        .unwrap()
        .points
        .into_iter()
        .map(|point| (point.attributes, point.count))
        .collect();
    outcomes.sort_by_key(|(attributes, _)| attributes[1].value.to_string());
    let outcome = |settled: &'static str| {
        vec![
            KeyValue::new("messaging.destination.name", "orders.order_placed.v1"),
            KeyValue::new("sisa.messaging.outcome", settled),
        ]
    };
    assert_eq!(outcomes, [(outcome("reject"), 1), (outcome("retry"), 1)]);
}
