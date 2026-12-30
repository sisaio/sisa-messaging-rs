//! The transport: a JetStream context and the settings it was made with.

use std::error::Error;
use std::sync::Arc;

use async_nats::{ConnectOptions, HeaderMap, HeaderValue, ServerAddr, jetstream};
use bytes::Bytes;
use sisa_messaging_core::{Envelope, MessageType, TransportError, TransportPublisher};

use crate::{NatsSettings, binding};

/// The header that JetStream deduplicates publishes by.
pub(crate) const MSG_ID: &str = "Nats-Msg-Id";

/// The prefix of the CloudEvents attributes' headers in the NATS binding.
pub(crate) const CE: &str = "ce-";

/// The NATS JetStream transport. Clones share one connection.
///
/// It publishes each envelope to `{prefix}.{message type}` as the CloudEvents NATS binding says,
/// in binary mode: every attribute in a `ce-` header, such as `ce-id` and `ce-type`, with its value
/// percent-encoded as the binding asks, and the data as the body. It also sets `Nats-Msg-Id` to
/// the message id, so the stream drops a second publish of one message inside its duplicate
/// window.
#[derive(Debug, Clone)]
pub struct NatsTransport {
    jetstream: jetstream::Context,
    settings: Arc<NatsSettings>,
}

impl NatsTransport {
    /// Connects to the server, and creates the stream that captures `{prefix}.>`, or updates it
    /// to the settings when it exists.
    ///
    /// # Errors
    ///
    /// [`TransportError::Broker`] when the URL is invalid, the server can't be reached or refuses
    /// the login, or it refuses the stream, such as for a stream name or prefix it doesn't allow.
    pub async fn connect(settings: NatsSettings) -> Result<Self, TransportError> {
        let servers: Vec<ServerAddr> = settings
            .url
            .split(',')
            .map(|url| url.trim().parse())
            .collect::<Result<_, _>>()
            .map_err(|error| broker("reading the NATS URL", error))?;
        let options = login(&servers).map_err(|problem| broker("reading the NATS URL", problem))?;
        let client = options
            .connect(servers)
            .await
            .map_err(|error| broker("connecting to NATS", error))?;
        let jetstream = jetstream::new(client);

        let stream = jetstream::stream::Config {
            name: settings.stream.clone(),
            subjects: vec![format!("{}.>", settings.prefix)],
            duplicate_window: settings.duplicate_window,
            ..Default::default()
        };
        jetstream
            .create_or_update_stream(stream)
            .await
            .map_err(|error| broker("creating the JetStream stream", error))?;

        Ok(Self {
            jetstream,
            settings: Arc::new(settings),
        })
    }

    /// The settings the transport was made with.
    #[must_use]
    pub fn settings(&self) -> &NatsSettings {
        &self.settings
    }

    pub(crate) fn jetstream(&self) -> &jetstream::Context {
        &self.jetstream
    }

    pub(crate) fn subject(&self, message_type: &MessageType) -> Result<String, TransportError> {
        if message_type.as_str().starts_with("_error.") {
            return Err(broker(
                "choosing a NATS subject",
                "the _error prefix is reserved for error subjects",
            ));
        }
        Ok(format!("{}.{message_type}", self.settings.prefix))
    }

    // Publishes and waits for the JetStream acknowledgement. A duplicate is acked too: the stream
    // already has the message.
    pub(crate) async fn publish_to(
        &self,
        subject: String,
        headers: HeaderMap,
        data: Bytes,
    ) -> Result<(), TransportError> {
        let ack = self
            .jetstream
            .publish_with_headers(subject, headers, data)
            .await
            .map_err(|error| broker("publishing to JetStream", error))?;
        ack.await
            .map_err(|error| broker("waiting for the JetStream acknowledgement", error))?;
        Ok(())
    }
}

/// The client's options with the login of the first server whose URL has one. The client itself
/// leaves out what a URL holds before its `@`.
fn login(servers: &[ServerAddr]) -> Result<ConnectOptions, String> {
    let options = ConnectOptions::new();
    let Some((server, user)) = servers
        .iter()
        .find_map(|server| Some((server, server.username()?)))
    else {
        return Ok(options);
    };

    // The problem doesn't name the login, which mustn't reach a log.
    let decoded = |text| {
        binding::percent_decode(text).map_err(|problem| format!("the login of the URL {problem}"))
    };

    Ok(match server.password() {
        Some(password) => options.user_and_password(decoded(user)?, decoded(password)?),
        None => options.token(decoded(user)?),
    })
}

impl TransportPublisher for NatsTransport {
    async fn publish(&self, envelope: &Envelope) -> Result<(), TransportError> {
        self.publish_to(
            self.subject(&envelope.message_type)?,
            headers(envelope),
            envelope.data.clone(),
        )
        .await
    }
}

/// The NATS headers of an envelope: its CloudEvents attributes as percent-encoded `ce-` headers,
/// and its id as `Nats-Msg-Id`.
fn headers(envelope: &Envelope) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in envelope.to_attributes() {
        insert(&mut headers, &name, &value);
    }
    headers.insert(MSG_ID, envelope.id.to_string());
    headers
}

/// Sets the `ce-` header of an attribute. Percent-encoding leaves only printable ASCII, so a
/// line break can't end the header early.
pub(crate) fn insert(headers: &mut HeaderMap, attribute: &str, value: &str) {
    headers.insert(
        format!("{CE}{attribute}"),
        HeaderValue::from_lossy(&binding::encode(value)),
    );
}

pub(crate) fn broker(
    context: &'static str,
    error: impl Into<Box<dyn Error + Send + Sync>>,
) -> TransportError {
    TransportError::Broker {
        context,
        source: error.into(),
    }
}
