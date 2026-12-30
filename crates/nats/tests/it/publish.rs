use std::time::Duration;

use sisa_messaging_core::{Correlation, MessageId, TraceContext, TransportPublisher};
use sisa_messaging_nats::NatsTransport;
use sisa_messaging_testing::Nats;

use crate::common::{envelope, settings, stored_messages};

#[tokio::test]
async fn connect_creates_the_stream_on_the_prefix() {
    let nats = Nats::start().await;

    NatsTransport::connect(settings(&nats)).await.unwrap();

    let mut stream = nats.jetstream().await.get_stream("SISA").await.unwrap();
    let config = &stream.info().await.unwrap().config;
    assert_eq!(config.subjects, ["sisa.>"]);
    assert_eq!(config.duplicate_window, Duration::from_secs(120));
}

#[tokio::test]
async fn connect_logs_in_as_the_user_of_the_url() {
    let nats = Nats::start_with_login("billing", "p@ss word").await;
    let mut settings = settings(&nats);
    let url = settings.url.clone();
    assert!(NatsTransport::connect(settings.clone()).await.is_err());

    settings.url = url.replace("://", "://billing:p%40ss%20word@");
    let transport = NatsTransport::connect(settings).await.unwrap();

    transport.publish(&envelope()).await.unwrap();
}

#[tokio::test]
async fn connect_takes_a_list_of_servers() {
    let nats = Nats::start().await;
    let mut settings = settings(&nats);
    // Nothing listens on the first one's port.
    settings.url = format!("nats://127.0.0.1:1, {}", settings.url);

    let transport = NatsTransport::connect(settings).await.unwrap();

    transport.publish(&envelope()).await.unwrap();
}

#[tokio::test]
async fn connect_updates_an_existing_stream() {
    let nats = Nats::start().await;
    NatsTransport::connect(settings(&nats)).await.unwrap();

    let mut changed = settings(&nats);
    changed.duplicate_window = Duration::from_secs(30);
    NatsTransport::connect(changed).await.unwrap();

    let mut stream = nats.jetstream().await.get_stream("SISA").await.unwrap();
    let config = &stream.info().await.unwrap().config;
    assert_eq!(config.duplicate_window, Duration::from_secs(30));
}

#[tokio::test]
async fn publish_writes_the_cloudevents_headers_and_the_data() {
    let nats = Nats::start().await;
    let transport = NatsTransport::connect(settings(&nats)).await.unwrap();
    let mut envelope = envelope();
    envelope.subject = Some("42".into());
    envelope.correlation = Correlation::new(Some(MessageId::new()), None);
    envelope.trace = Some(TraceContext::new(
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        Some("vendor=1".into()),
    ));
    envelope.extensions.insert("tenant", "acme").unwrap();

    transport.publish(&envelope).await.unwrap();

    let stream = nats.jetstream().await.get_stream("SISA").await.unwrap();
    let message = stream.get_raw_message(1).await.unwrap();
    assert_eq!(message.subject.as_str(), "sisa.orders.order_placed.v1");
    assert_eq!(message.payload, envelope.data);
    let header = |name: &str| {
        message
            .headers
            .get(name)
            .map(|value| value.as_str().to_owned())
    };
    let id = envelope.id.to_string();
    assert_eq!(header("Nats-Msg-Id").as_deref(), Some(id.as_str()));
    for (name, value) in envelope.to_attributes() {
        assert_eq!(header(&format!("ce-{name}")), Some(value), "ce-{name}");
    }
    assert_eq!(header("ce-specversion").as_deref(), Some("1.0"));
    assert_eq!(header("ce-type").as_deref(), Some("orders.order_placed.v1"));
    assert_eq!(header("ce-tenant").as_deref(), Some("acme"));
    let attributes = message
        .headers
        .iter()
        .filter(|(name, _)| name.to_string().starts_with("ce-"))
        .count();
    assert_eq!(attributes, envelope.to_attributes().len());
}

#[tokio::test]
async fn a_second_publish_of_one_id_inside_the_window_is_dropped() {
    let nats = Nats::start().await;
    let transport = NatsTransport::connect(settings(&nats)).await.unwrap();
    let envelope = envelope();

    transport.publish(&envelope).await.unwrap();
    transport.publish(&envelope).await.unwrap();
    transport.publish(&crate::common::envelope()).await.unwrap();

    assert_eq!(stored_messages(&nats).await, 2);
}

#[tokio::test]
async fn a_publish_while_the_server_is_down_errors() {
    let nats = Nats::start_restartable().await;
    let transport = NatsTransport::connect(settings(&nats)).await.unwrap();

    nats.stop().await;

    assert!(transport.publish(&envelope()).await.is_err());
}

#[tokio::test]
async fn connect_to_a_server_that_is_down_errors() {
    let nats = Nats::start_restartable().await;
    let settings = settings(&nats);
    nats.stop().await;

    assert!(NatsTransport::connect(settings).await.is_err());
}

#[tokio::test]
async fn publish_percent_encodes_the_header_values() {
    let nats = Nats::start().await;
    let transport = NatsTransport::connect(settings(&nats)).await.unwrap();
    let mut envelope = envelope();
    envelope.subject = Some("Euro € 😀".into());
    envelope
        .extensions
        .insert("note", "42\r\nce-type: forged")
        .unwrap();

    transport.publish(&envelope).await.unwrap();

    let stream = nats.jetstream().await.get_stream("SISA").await.unwrap();
    let message = stream.get_raw_message(1).await.unwrap();
    let header = |name: &str| message.headers.get(name).map(|value| value.as_str());
    // The binding's own example.
    assert_eq!(
        header("ce-subject"),
        Some("Euro%20%E2%82%AC%20%F0%9F%98%80")
    );
    // A line break can't end the header and forge another.
    assert_eq!(header("ce-note"), Some("42%0D%0Ace-type:%20forged"));
    assert_eq!(header("ce-type"), Some("orders.order_placed.v1"));
}
