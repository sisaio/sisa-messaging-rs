use std::collections::HashSet;
use std::time::{Duration, Instant};

use redis::streams::{StreamPendingCountReply, StreamPendingId, StreamReadReply};
use sisa_messaging_core::{
    Deliveries, Delivery, EndpointSpec, MessageType, TransportPublisher, TransportSubscriber,
};
use sisa_messaging_redis::{RedisDelivery, RedisTransport};
use sisa_messaging_testing::{Redis, eventually};

use crate::common::{append_raw, envelope, envelope_of, next, next_within, settings, stored};

fn billing() -> EndpointSpec {
    EndpointSpec::new(
        "billing",
        vec![MessageType::new("orders.order_placed.v1").unwrap()],
    )
}

// Long enough that a message that was going to come again would, with a one-second ack wait.
const QUIET: Duration = Duration::from_secs(3);

/// A transport whose unsettled deliveries come again after a second.
async fn quick(redis: &Redis) -> RedisTransport {
    let mut settings = settings(redis);
    settings.ack_wait = Duration::from_secs(1);
    RedisTransport::connect(settings).await.unwrap()
}

// Asserts that nothing comes within the quiet time, and that the consumer still delivers: a new
// message is the next to come, so neither a stalled consumer nor a late redelivery passes.
async fn assert_quiet(transport: &RedisTransport, deliveries: &mut Deliveries<RedisDelivery>) {
    assert!(next_within(deliveries, QUIET).await.is_none());
    let sentinel = envelope();
    transport.publish(&sentinel).await.unwrap();
    let delivery = next(deliveries).await;
    assert_eq!(delivery.envelope().id, sentinel.id);
    delivery.ack().await.unwrap();
}

#[tokio::test]
async fn an_endpoint_gets_the_published_envelope() {
    let redis = Redis::start().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    let mut envelope = envelope();
    envelope.subject = Some("Euro €".into());
    envelope.extensions.insert("tenant", "acme").unwrap();

    transport.publish(&envelope).await.unwrap();

    let delivery = next(&mut deliveries).await;
    assert_eq!(delivery.envelope(), &envelope);
    assert_eq!(delivery.attempt(), 1);
    delivery.ack().await.unwrap();
}

#[tokio::test]
async fn a_new_endpoint_gets_the_messages_already_in_its_streams() {
    let redis = Redis::start().await;
    let transport = quick(&redis).await;
    let earlier = envelope();
    transport.publish(&earlier).await.unwrap();

    let mut deliveries = transport.subscribe(&billing()).await.unwrap();

    let delivery = next(&mut deliveries).await;
    assert_eq!(delivery.envelope().id, earlier.id);
    delivery.ack().await.unwrap();
}

#[tokio::test]
async fn an_existing_endpoint_resumes_after_what_it_acked() {
    let redis = Redis::start().await;
    let transport = quick(&redis).await;
    let mut first = transport.subscribe(&billing()).await.unwrap();
    transport.publish(&envelope()).await.unwrap();
    next(&mut first).await.ack().await.unwrap();
    drop(first);

    let mut again = transport.subscribe(&billing()).await.unwrap();

    assert_quiet(&transport, &mut again).await;
}

#[tokio::test]
async fn two_instances_of_one_endpoint_share_its_messages() {
    let redis = Redis::start().await;
    let first = quick(&redis).await;
    let second = quick(&redis).await;
    let mut first_deliveries = first.subscribe(&billing()).await.unwrap();
    let mut second_deliveries = second.subscribe(&billing()).await.unwrap();

    let mut published = HashSet::new();
    for _ in 0..20 {
        let envelope = envelope();
        published.insert(envelope.id);
        first.publish(&envelope).await.unwrap();
    }

    let mut received = HashSet::new();
    let mut by_second = 0;
    while received.len() < published.len() {
        let (delivery, from_second) = tokio::select! {
            delivery = next(&mut first_deliveries) => (delivery, false),
            delivery = next(&mut second_deliveries) => (delivery, true),
        };
        by_second += usize::from(from_second);
        assert!(
            received.insert(delivery.envelope().id),
            "a message came twice"
        );
        delivery.ack().await.unwrap();
    }
    assert_eq!(received, published);
    assert!(
        by_second > 0 && by_second < 20,
        "{by_second} of 20 went to the second"
    );
    for deliveries in [&mut first_deliveries, &mut second_deliveries] {
        assert!(next_within(deliveries, QUIET).await.is_none());
    }
}

#[tokio::test]
async fn each_endpoint_gets_every_message_of_its_types() {
    let redis = Redis::start().await;
    let transport = quick(&redis).await;
    let shipping = EndpointSpec::new(
        "shipping",
        vec![
            MessageType::new("orders.order_placed.v1").unwrap(),
            MessageType::new("orders.order_paid.v1").unwrap(),
        ],
    );
    let mut billing_deliveries = transport.subscribe(&billing()).await.unwrap();
    let mut shipping_deliveries = transport.subscribe(&shipping).await.unwrap();

    let placed = envelope();
    let paid = envelope_of("orders.order_paid.v1");
    transport.publish(&placed).await.unwrap();
    transport.publish(&paid).await.unwrap();

    let billed = next(&mut billing_deliveries).await;
    assert_eq!(billed.envelope().id, placed.id);
    billed.ack().await.unwrap();

    let mut shipped = HashSet::new();
    for _ in 0..2 {
        let delivery = next(&mut shipping_deliveries).await;
        shipped.insert(delivery.envelope().id);
        delivery.ack().await.unwrap();
    }
    assert_eq!(shipped, HashSet::from([placed.id, paid.id]));
    assert_quiet(&transport, &mut billing_deliveries).await;
}

#[tokio::test]
async fn messages_of_several_types_published_together_all_come_at_once() {
    let redis = Redis::start().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();
    let shipping = EndpointSpec::new(
        "shipping",
        vec![
            MessageType::new("orders.order_placed.v1").unwrap(),
            MessageType::new("orders.order_paid.v1").unwrap(),
        ],
    );
    let mut deliveries = transport.subscribe(&shipping).await.unwrap();
    // The reader reads only when asked, so while one message is in the handler its next read
    // finds an entry in both streams.
    transport.publish(&envelope()).await.unwrap();
    let handled = next(&mut deliveries).await;
    transport.publish(&envelope()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let placed = envelope();
    let paid = envelope_of("orders.order_paid.v1");
    transport.publish(&placed).await.unwrap();
    transport.publish(&paid).await.unwrap();
    handled.ack().await.unwrap();
    next(&mut deliveries).await.ack().await.unwrap();

    let mut shipped = HashSet::new();
    for _ in 0..2 {
        let delivery = next_within(&mut deliveries, Duration::from_secs(5))
            .await
            .expect("both messages well within the ack wait");
        assert_eq!(delivery.attempt(), 1);
        shipped.insert(delivery.envelope().id);
        delivery.ack().await.unwrap();
    }
    assert_eq!(shipped, HashSet::from([placed.id, paid.id]));
}

#[tokio::test]
async fn a_held_retry_isnt_taken_over_while_its_endpoint_is_busy() {
    let redis = Redis::start().await;
    let first = quick(&redis).await;
    let second = quick(&redis).await;
    let mut first_deliveries = first.subscribe(&billing()).await.unwrap();
    let retried = envelope();
    first.publish(&retried).await.unwrap();
    let delay = Duration::from_secs(3);
    let retrying = next(&mut first_deliveries).await;
    let retried_at = Instant::now();
    retrying.retry(delay).await.unwrap();
    // A second message waits while the endpoint is busy.
    first.publish(&envelope()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut second_deliveries = second.subscribe(&billing()).await.unwrap();

    // The second instance may read the waiting message.
    let until = retried_at + delay - Duration::from_millis(500);
    while let Some(delivery) = next_within(
        &mut second_deliveries,
        until.saturating_duration_since(Instant::now()),
    )
    .await
    {
        assert_ne!(
            delivery.envelope().id,
            retried.id,
            "taken over after {:?}",
            retried_at.elapsed()
        );
        delivery.ack().await.unwrap();
    }
}

#[tokio::test]
async fn a_retried_message_comes_again_after_its_delay() {
    let redis = Redis::start().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    let envelope = envelope();
    transport.publish(&envelope).await.unwrap();

    let delay = Duration::from_secs(2);
    let retrying = next(&mut deliveries).await;
    let retried_at = Instant::now();
    retrying.retry(delay).await.unwrap();

    let delivery = next(&mut deliveries).await;
    assert!(retried_at.elapsed() >= delay);
    assert_eq!(delivery.envelope().id, envelope.id);
    assert_eq!(delivery.attempt(), 2);
    delivery.ack().await.unwrap();
}

#[tokio::test]
async fn a_retry_longer_than_the_ack_wait_comes_after_its_delay_on_any_instance() {
    let redis = Redis::start().await;
    let first = quick(&redis).await;
    let second = quick(&redis).await;
    let mut first_deliveries = first.subscribe(&billing()).await.unwrap();
    let envelope = envelope();
    first.publish(&envelope).await.unwrap();
    let delay = Duration::from_secs(3);
    let retrying = next(&mut first_deliveries).await;
    let retried_at = Instant::now();
    retrying.retry(delay).await.unwrap();
    let mut second_deliveries = second.subscribe(&billing()).await.unwrap();

    let delivery = tokio::select! {
        delivery = next(&mut first_deliveries) => delivery,
        delivery = next(&mut second_deliveries) => delivery,
    };

    assert!(retried_at.elapsed() >= delay, "{:?}", retried_at.elapsed());
    assert_eq!(delivery.envelope().id, envelope.id);
    assert_eq!(delivery.attempt(), 2);
    delivery.ack().await.unwrap();
}

#[tokio::test]
async fn a_held_retry_taken_over_elsewhere_isnt_taken_back() {
    let redis = Redis::start().await;
    let mut settings = settings(&redis);
    settings.ack_wait = Duration::from_secs(3);
    let transport = RedisTransport::connect(settings).await.unwrap();
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    transport.publish(&envelope()).await.unwrap();
    next(&mut deliveries)
        .await
        .retry(Duration::from_secs(2))
        .await
        .unwrap();
    // Another instance takes the entry over, as after this one stalled past the ack wait.
    let held = pending_entries(&redis).await;
    assert_eq!(held.len(), 1);
    let id = held[0].id.clone();
    redis::cmd("XCLAIM")
        .arg("sisa:orders.order_placed.v1")
        .arg("billing")
        .arg("elsewhere")
        .arg(0)
        .arg(&id)
        .arg("JUSTID")
        .query_async::<Vec<String>>(&mut redis.connection().await)
        .await
        .unwrap();

    // Neither the refresh at half the ack wait nor the due delivery after it claims it back,
    // before the ack wait lets this instance take it over from the other.
    assert!(
        next_within(&mut deliveries, Duration::from_millis(2500))
            .await
            .is_none()
    );
    let pending = pending_entries(&redis).await;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].consumer, "elsewhere");
}

/// The billing group's pending entries.
async fn pending_entries(redis: &Redis) -> Vec<StreamPendingId> {
    let reply: StreamPendingCountReply = redis::cmd("XPENDING")
        .arg("sisa:orders.order_placed.v1")
        .arg("billing")
        .arg("-")
        .arg("+")
        .arg(10)
        .query_async(&mut redis.connection().await)
        .await
        .unwrap();
    reply.ids
}

#[tokio::test]
async fn a_rejected_or_acked_message_doesnt_come_again() {
    let redis = Redis::start().await;
    let transport = quick(&redis).await;
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();

    transport.publish(&envelope()).await.unwrap();
    next(&mut deliveries).await.reject().await.unwrap();
    transport.publish(&envelope()).await.unwrap();
    next(&mut deliveries).await.ack().await.unwrap();

    assert_quiet(&transport, &mut deliveries).await;
}

#[tokio::test]
async fn an_unsettled_message_comes_again_after_the_ack_wait() {
    let redis = Redis::start().await;
    let transport = quick(&redis).await;
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    let envelope = envelope();
    transport.publish(&envelope).await.unwrap();

    drop(next(&mut deliveries).await);

    let delivery = next(&mut deliveries).await;
    assert_eq!(delivery.envelope().id, envelope.id);
    assert_eq!(delivery.attempt(), 2);
    delivery.ack().await.unwrap();
}

#[tokio::test]
async fn another_instance_takes_over_the_messages_of_one_that_stopped() {
    let redis = Redis::start().await;
    let stopped = quick(&redis).await;
    let mut stopped_deliveries = stopped.subscribe(&billing()).await.unwrap();
    let envelope = envelope();
    stopped.publish(&envelope).await.unwrap();
    let unsettled = next(&mut stopped_deliveries).await;
    drop(stopped_deliveries);
    let running = quick(&redis).await;

    let mut deliveries = running.subscribe(&billing()).await.unwrap();

    let delivery = next(&mut deliveries).await;
    assert_eq!(delivery.envelope().id, envelope.id);
    assert_eq!(delivery.attempt(), 2);
    delivery.ack().await.unwrap();
    // The first instance's late ack finds nothing left to settle.
    unsettled.ack().await.unwrap();
}

#[tokio::test]
async fn consumption_resumes_after_the_server_restarts() {
    let redis = Redis::start_restartable().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    transport.publish(&envelope()).await.unwrap();
    next(&mut deliveries).await.ack().await.unwrap();

    redis.stop().await;
    redis.restart().await;
    let envelope = envelope();
    // The connection comes back on its own; a publish fails until it has.
    let deadline = Instant::now() + Duration::from_secs(30);
    while transport.publish(&envelope).await.is_err() {
        assert!(Instant::now() < deadline, "no publish after the restart");
    }

    let delivery = next_within(&mut deliveries, Duration::from_secs(30))
        .await
        .expect("a delivery after the restart");
    assert_eq!(delivery.envelope().id, envelope.id);
    delivery.ack().await.unwrap();
}

#[tokio::test]
async fn an_error_copy_goes_to_the_error_stream() {
    let redis = Redis::start().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();
    let mut envelope = envelope();
    envelope
        .extensions
        .insert("errormessage", "card declined\nretry later")
        .unwrap();

    transport.publish_error("billing", &envelope).await.unwrap();

    let copies = stored(&redis, "sisa:_error:billing").await;
    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0]["ce_id"], envelope.id.to_string());
    assert_eq!(copies[0]["ce_errormessage"], "card declined\nretry later");
    assert_eq!(copies[0]["data"], r#"{"id":42}"#);
}

#[tokio::test]
async fn a_message_that_isnt_an_envelope_goes_to_the_error_stream() {
    let redis = Redis::start().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    append_raw(
        &redis,
        "sisa:orders.order_placed.v1",
        &[("origin", b"legacy"), ("data", b"plain")],
    )
    .await;
    let envelope = envelope();
    transport.publish(&envelope).await.unwrap();

    let delivery = next(&mut deliveries).await;
    assert_eq!(delivery.envelope().id, envelope.id);
    delivery.ack().await.unwrap();

    let copies = stored(&redis, "sisa:_error:billing").await;
    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0]["origin"], "legacy");
    assert_eq!(copies[0]["data"], "plain");
    assert_eq!(copies[0]["ce_errorendpoint"], "billing");
    assert_eq!(copies[0]["ce_errortype"], "invalid_envelope");
    assert_eq!(
        copies[0]["ce_errormessage"],
        "missing CloudEvents attribute `specversion`"
    );
}

/// The `XADD` of a valid envelope's fields, with `extra` after them.
fn raw_envelope(id: &str, extra: &[(&[u8], &[u8])]) -> redis::Cmd {
    let mut command = redis::cmd("XADD");
    command.arg("sisa:orders.order_placed.v1").arg("*");
    for (name, value) in [
        (b"ce_specversion".as_slice(), b"1.0".as_slice()),
        (b"ce_id", id.as_bytes()),
        (b"ce_type", b"orders.order_placed.v1"),
        (b"ce_source", b"/orders"),
        (b"ce_time", b"2026-11-20T00:00:00Z"),
        (b"ce_datacontenttype", b"application/json"),
    ]
    .into_iter()
    .chain(extra.iter().copied())
    {
        command.arg(name).arg(value);
    }
    command.arg("data").arg(b"{}".as_slice());
    command
}

#[tokio::test]
async fn an_entry_with_a_field_name_that_isnt_utf8_goes_to_the_error_stream() {
    let redis = Redis::start().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    let id = envelope().id.to_string();
    raw_envelope(&id, &[(b"ce_\xffx", b"legacy")])
        .query_async::<String>(&mut redis.connection().await)
        .await
        .unwrap();
    let envelope = envelope();
    transport.publish(&envelope).await.unwrap();

    let delivery = next(&mut deliveries).await;
    assert_eq!(delivery.envelope().id, envelope.id);
    delivery.ack().await.unwrap();

    // The copy keeps the name as it came, and the error names it.
    let copies: Vec<(String, Vec<Vec<u8>>)> = redis::cmd("XRANGE")
        .arg("sisa:_error:billing")
        .arg("-")
        .arg("+")
        .query_async(&mut redis.connection().await)
        .await
        .unwrap();
    assert_eq!(copies.len(), 1);
    let fields = &copies[0].1;
    let field = |name: &[u8]| {
        fields
            .chunks(2)
            .find(|pair| pair[0] == name)
            .map(|pair| pair[1].clone())
    };
    assert_eq!(field(b"ce_\xffx"), Some(b"legacy".to_vec()));
    assert_eq!(field(b"ce_id"), Some(id.into_bytes()));
    assert_eq!(
        field(b"ce_errormessage"),
        Some(
            "the field name ce_\u{fffd}x isn't UTF-8 text"
                .as_bytes()
                .to_vec()
        )
    );
}

#[tokio::test]
async fn a_content_type_field_is_read_only_without_the_cloudevents_attribute() {
    let redis = Redis::start().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    let id = envelope().id.to_string();
    raw_envelope(&id, &[(b"content-type", b"\xff")])
        .query_async::<String>(&mut redis.connection().await)
        .await
        .unwrap();

    let delivery = next(&mut deliveries).await;
    assert_eq!(delivery.envelope().id.to_string(), id);
    delivery.ack().await.unwrap();
}

#[tokio::test]
async fn an_entry_read_with_others_isnt_taken_over_while_it_waits() {
    let redis = Redis::start().await;
    let first = quick(&redis).await;
    let second = quick(&redis).await;
    let shipping = EndpointSpec::new(
        "shipping",
        vec![
            MessageType::new("orders.order_placed.v1").unwrap(),
            MessageType::new("orders.order_paid.v1").unwrap(),
        ],
    );
    let mut first_deliveries = first.subscribe(&shipping).await.unwrap();
    first.publish(&envelope()).await.unwrap();
    let paid = envelope_of("orders.order_paid.v1");
    first.publish(&paid).await.unwrap();
    // One read returns both, and the paid one waits while the handler takes past the ack wait.
    let handled = next(&mut first_deliveries).await;
    let mut second_deliveries = second.subscribe(&shipping).await.unwrap();
    let until = Instant::now() + Duration::from_millis(2500);
    while let Some(delivery) = next_within(
        &mut second_deliveries,
        until.saturating_duration_since(Instant::now()),
    )
    .await
    {
        // The handled one may be taken over: its handler ran past the ack wait.
        assert_ne!(delivery.envelope().id, paid.id);
        delivery.ack().await.unwrap();
    }
    handled.ack().await.unwrap();

    let delivery = next(&mut first_deliveries).await;
    assert_eq!(delivery.envelope().id, paid.id);
    assert_eq!(delivery.attempt(), 1);
    delivery.ack().await.unwrap();
}

#[tokio::test]
async fn an_entry_without_data_goes_to_the_error_stream() {
    let redis = Redis::start().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    let envelope = envelope();
    let id = envelope.id.to_string();
    append_raw(
        &redis,
        "sisa:orders.order_placed.v1",
        &[
            ("ce_specversion", b"1.0"),
            ("ce_id", id.as_bytes()),
            ("ce_type", b"orders.order_placed.v1"),
            ("ce_source", b"/orders"),
            ("ce_datacontenttype", b"application/json"),
        ],
    )
    .await;

    // The read that the endpoint asks for moves it.
    assert!(
        next_within(&mut deliveries, Duration::from_secs(1))
            .await
            .is_none()
    );
    eventually("the entry is in the error stream", async || {
        stored(&redis, "sisa:_error:billing").await.len() == 1
    })
    .await;
    let copies = stored(&redis, "sisa:_error:billing").await;
    assert_eq!(copies[0]["ce_id"], id);
    assert_eq!(copies[0]["ce_errormessage"], "the entry has no data field");
}

#[tokio::test]
async fn ce_fields_are_read_without_regard_to_case() {
    let redis = Redis::start().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    let envelope = envelope();
    let id = envelope.id.to_string();
    let time = envelope.time.to_string();
    append_raw(
        &redis,
        "sisa:orders.order_placed.v1",
        &[
            ("Ce_Specversion", b"1.0"),
            ("CE_ID", id.as_bytes()),
            ("ce_Type", b"orders.order_placed.v1"),
            ("ce_source", b"/orders"),
            ("ce_time", time.as_bytes()),
            ("ce_datacontenttype", b"application/json"),
            ("data", br#"{"id":42}"#),
        ],
    )
    .await;

    let delivery = next(&mut deliveries).await;
    assert_eq!(delivery.envelope(), &envelope);
    delivery.ack().await.unwrap();
}

#[tokio::test]
async fn the_kafka_content_type_field_names_the_content_type() {
    let redis = Redis::start().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    let envelope = envelope();
    let id = envelope.id.to_string();
    let time = envelope.time.to_string();
    append_raw(
        &redis,
        "sisa:orders.order_placed.v1",
        &[
            ("ce_specversion", b"1.0"),
            ("ce_id", id.as_bytes()),
            ("ce_type", b"orders.order_placed.v1"),
            ("ce_source", b"/orders"),
            ("ce_time", time.as_bytes()),
            ("content-type", b"application/json"),
            ("data", br#"{"id":42}"#),
        ],
    )
    .await;

    let delivery = next(&mut deliveries).await;
    assert_eq!(
        delivery.envelope().content_type.as_str(),
        "application/json"
    );
    delivery.ack().await.unwrap();
}

#[tokio::test]
async fn a_deleted_stream_gets_the_group_back() {
    let redis = Redis::start().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    redis::cmd("DEL")
        .arg("sisa:orders.order_placed.v1")
        .query_async::<()>(&mut redis.connection().await)
        .await
        .unwrap();
    // The look that finds no group recreates it, while nothing is asked for.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let envelope = envelope();
    transport.publish(&envelope).await.unwrap();

    let delivery = next(&mut deliveries).await;
    assert_eq!(delivery.envelope().id, envelope.id);
    delivery.ack().await.unwrap();
}

#[tokio::test]
async fn an_endpoint_without_message_types_is_refused() {
    let redis = Redis::start().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();

    let refused = transport
        .subscribe(&EndpointSpec::new("billing", Vec::new()))
        .await;

    assert!(refused.is_err());
}

#[tokio::test]
async fn streams_that_get_no_more_messages_are_trimmed_by_the_max_age() {
    let redis = Redis::start().await;
    let mut settings = settings(&redis);
    // Looks every 10 ms, so the clean-up comes every 600 ms.
    settings.ack_wait = Duration::from_millis(40);
    settings.max_age = Some(Duration::from_millis(200));
    let transport = RedisTransport::connect(settings).await.unwrap();
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    transport.publish(&envelope()).await.unwrap();
    next(&mut deliveries).await.ack().await.unwrap();
    transport
        .publish_error("billing", &envelope())
        .await
        .unwrap();
    assert_eq!(stored(&redis, "sisa:_error:billing").await.len(), 1);

    // Nothing is published again: only the endpoint's clean-up can trim them.
    eventually("both streams are trimmed", async || {
        assert!(
            next_within(&mut deliveries, Duration::from_millis(50))
                .await
                .is_none()
        );
        stored(&redis, "sisa:_error:billing").await.is_empty()
            && stored(&redis, "sisa:orders.order_placed.v1")
                .await
                .is_empty()
    })
    .await;
}

// Takes and acks deliveries until it has seen `count` messages: one acked later than the short ack
// wait comes twice. It asks for none after them, so the endpoint's looks don't wait on a read.
async fn ack_all(deliveries: &mut Deliveries<RedisDelivery>, count: usize) {
    let mut seen = HashSet::new();
    while seen.len() < count {
        let delivery = next(deliveries).await;
        seen.insert(delivery.envelope().id);
        delivery.ack().await.unwrap();
    }
}

#[tokio::test]
async fn only_what_every_endpoint_has_handled_is_trimmed() {
    let redis = Redis::start().await;
    let mut settings = settings(&redis);
    // Looks every 10 ms, so the clean-up comes every 600 ms.
    settings.ack_wait = Duration::from_millis(40);
    settings.trim_handled = true;
    let transport = RedisTransport::connect(settings).await.unwrap();
    let stream = "sisa:orders.order_placed.v1";
    let mut first = transport.subscribe(&billing()).await.unwrap();
    // A group that hasn't read anything, as of an endpoint that is down.
    redis::cmd("XGROUP")
        .arg(&["CREATE", stream, "shipping", "0"])
        .query_async::<()>(&mut redis.connection().await)
        .await
        .unwrap();
    for _ in 0..5 {
        transport.publish(&envelope()).await.unwrap();
    }
    transport
        .publish_error("billing", &envelope())
        .await
        .unwrap();
    ack_all(&mut first, 5).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(stored(&redis, stream).await.len(), 5, "shipping reads none");

    // It reads all five, is rewound to read them again, and acks all but the third.
    let read: StreamReadReply = redis::cmd("XREADGROUP")
        .arg(&["GROUP", "shipping", "one", "STREAMS", stream, ">"])
        .query_async(&mut redis.connection().await)
        .await
        .unwrap();
    let ids: Vec<&str> = read.keys[0].ids.iter().map(|id| id.id.as_str()).collect();
    let ack = async |handled: &[&str]| {
        redis::cmd("XACK")
            .arg(stream)
            .arg("shipping")
            .arg(handled)
            .query_async::<()>(&mut redis.connection().await)
            .await
            .unwrap();
    };
    let set_id = async |id: &str| {
        redis::cmd("XGROUP")
            .arg(&["SETID", stream, "shipping", id])
            .query_async::<()>(&mut redis.connection().await)
            .await
            .unwrap();
    };
    set_id("0").await;
    ack(&[ids[0], ids[1], ids[3], ids[4]]).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(stored(&redis, stream).await.len(), 5, "shipping is rewound");

    // It has read them all again, so the third and what follows it stay.
    set_id(ids[4]).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(stored(&redis, stream).await.len(), 3, "shipping holds one");

    ack(&[ids[2]]).await;
    eventually("all but the last entry are trimmed", async || {
        stored(&redis, stream).await.len() == 1
    })
    .await;
    assert_eq!(stored(&redis, "sisa:_error:billing").await.len(), 1);
}

#[tokio::test]
async fn handled_entries_stay_by_default() {
    let redis = Redis::start().await;
    let mut settings = settings(&redis);
    settings.ack_wait = Duration::from_millis(40);
    let transport = RedisTransport::connect(settings).await.unwrap();
    let mut deliveries = transport.subscribe(&billing()).await.unwrap();
    for _ in 0..2 {
        transport.publish(&envelope()).await.unwrap();
    }

    ack_all(&mut deliveries, 2).await;
    tokio::time::sleep(Duration::from_secs(2)).await;

    assert_eq!(stored(&redis, "sisa:orders.order_placed.v1").await.len(), 2);
}

// Leave a full backlog with an absent consumer, already idle for the ack wait.
async fn pending_backlog(redis: &Redis, message_type: &str) {
    let mut connection = redis.connection().await;
    let stream = format!("sisa:{message_type}");
    let mut writes = redis::pipe();
    for _ in 0..500 {
        let message = envelope_of(message_type);
        writes.cmd("XADD").arg(&stream).arg("*");
        for (name, value) in message.to_attributes() {
            writes.arg(format!("ce_{name}")).arg(value);
        }
        writes.arg("data").arg(&message.data[..]);
    }
    let ids: Vec<String> = writes.query_async(&mut connection).await.unwrap();
    redis::cmd("XREADGROUP")
        .arg(&[
            "GROUP", "billing", "absent", "COUNT", "500", "STREAMS", &stream, ">",
        ])
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    redis::cmd("XCLAIM")
        .arg(&stream)
        .arg("billing")
        .arg("absent")
        .arg(0)
        .arg(ids)
        .arg(&["IDLE", "60000", "JUSTID"])
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_full_recovery_batch_makes_progress_on_both_streams() {
    let redis = Redis::start().await;
    let transport = RedisTransport::connect(settings(&redis)).await.unwrap();
    let types = ["orders.order_placed.v1", "orders.order_paid.v1"];
    let endpoint = EndpointSpec::new(
        "billing",
        types.map(|name| MessageType::new(name).unwrap()).into(),
    );
    let mut first = transport.subscribe(&endpoint).await.unwrap();
    let mut second = transport.subscribe(&endpoint).await.unwrap();
    for name in types {
        pending_backlog(&redis, name).await;
    }

    let mut seen = HashSet::new();
    let mut early = HashSet::new();
    for index in 0..1_000 {
        let delivery = tokio::select! {
            delivery = next(&mut first) => delivery,
            delivery = next(&mut second) => delivery,
        };
        if index < 200 {
            early.insert(delivery.envelope().message_type.clone());
        }
        assert!(seen.insert(delivery.envelope().id));
        delivery.ack().await.unwrap();
    }
    assert_eq!(early.len(), 2, "one stream displaced the other");
}
