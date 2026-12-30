//! What the NATS transport is configured with.

use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// The settings of the NATS transport.
///
/// Start from the defaults and change what differs, or read them from a configuration file with
/// serde, where a missing field keeps its default:
///
/// ```no_run
/// use sisa_messaging_nats::{NatsSettings, NatsTransport};
///
/// # async fn connect() -> Result<(), sisa_messaging_core::TransportError> {
/// let mut settings = NatsSettings::default();
/// settings.url = "nats://billing:secret@nats.internal:4222".into();
/// settings.prefix = "staging".into();
/// // A stream of its own: connecting sets the stream's subjects to `{prefix}.>`.
/// settings.stream = "SISA_STAGING".into();
/// let transport = NatsTransport::connect(settings).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct NatsSettings {
    /// The server to connect to, `nats://localhost:4222` by default, with the login to use:
    /// `nats://user:password@host` or `nats://token@host`, percent-encoded as in any URL. A
    /// comma-separated list names several servers of one cluster, which all take the first login
    /// in the list.
    pub url: String,
    /// The first subject token of every message, `sisa` by default: a message of type
    /// `orders.order_placed.v1` goes to `sisa.orders.order_placed.v1`. It keeps deployments
    /// that share a server apart, such as `prod` and `staging`, each with its own
    /// [`stream`](NatsSettings::stream).
    pub prefix: String,
    /// The JetStream stream that captures `{prefix}.>`, `SISA` by default. It is created when
    /// missing and updated to these settings when it exists.
    pub stream: String,
    /// How long the stream remembers a message id, so a second publish of the same id is
    /// dropped: two minutes by default, as in JetStream.
    pub duplicate_window: Duration,
    /// How long a consumer waits for a delivery to be settled before it delivers the message
    /// again: thirty seconds by default, as in JetStream.
    pub ack_wait: Duration,
}

impl Default for NatsSettings {
    fn default() -> Self {
        Self {
            url: "nats://localhost:4222".into(),
            prefix: "sisa".into(),
            stream: "SISA".into(),
            duplicate_window: Duration::from_secs(120),
            ack_wait: Duration::from_secs(30),
        }
    }
}

// Shows the settings with the login of each URL hidden, so they can go in logs.
impl fmt::Debug for NatsSettings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let servers: Vec<String> = self.url.split(',').map(without_login).collect();

        formatter
            .debug_struct("NatsSettings")
            .field("url", &servers.join(","))
            .field("prefix", &self.prefix)
            .field("stream", &self.stream)
            .field("duplicate_window", &self.duplicate_window)
            .field("ack_wait", &self.ack_wait)
            .finish()
    }
}

/// A server's URL with `***` for its login, if it has one: a password after a user, or a token.
/// Everything up to the last `@` counts as the login, so a password that isn't percent-encoded
/// as it should be isn't shown either.
fn without_login(url: &str) -> String {
    let start = url.find("://").map_or(0, |scheme| scheme + 3);

    match url[start..].rfind('@') {
        Some(at) => format!("{}***{}", &url[..start], &url[start + at..]),
        None => url.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::NatsSettings;

    fn shown(url: &str) -> String {
        let settings = NatsSettings {
            url: url.into(),
            ..NatsSettings::default()
        };

        format!("{settings:?}")
    }

    #[test]
    fn debug_hides_the_login_of_every_url() {
        for url in [
            "nats://billing:s3cret@a:4222,nats://billing:s3cret@b:4222",
            // A token, which NATS takes in place of a user.
            "nats://s3cret@a:4222,s3cret@b:4222",
            // The characters a URL can't hold as they are.
            "nats://billing:s3cret/s3cret?s3cret@a:4222,nats://b:4222",
        ] {
            let shown = shown(url);
            // The message names no URL, which would show the login if this failed.
            assert!(!shown.contains("s3cret"), "the login is shown");
            assert!(shown.contains("a:4222") && shown.contains("b:4222"));
        }
    }

    #[test]
    fn debug_shows_a_url_without_a_login_as_it_is() {
        assert!(shown("nats://a:4222,nats://b:4222").contains("nats://a:4222,nats://b:4222"));
    }
}
