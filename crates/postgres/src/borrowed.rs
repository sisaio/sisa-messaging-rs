//! A pool's connection for one of the dispatcher's calls.

use std::ops::{Deref, DerefMut};

use sqlx::pool::PoolConnection;
use sqlx::{PgConnection, PgPool, Postgres};

/// A connection that goes back to its pool once its call ended, and is closed when the call is
/// dropped before that.
///
/// The dispatcher drops a call the database never answers. sqlx asks a connection for a sign of
/// life before the pool takes it back, and waits for the answer without a limit, so a silent one
/// would keep its place in the pool, and each round would lose one more.
pub(crate) struct Borrowed(Option<PoolConnection<Postgres>>);

impl Borrowed {
    pub(crate) async fn from(pool: &PgPool) -> Result<Self, sqlx::Error> {
        Ok(Self(Some(pool.acquire().await?)))
    }

    /// Gives the connection back: its call ended, well or not.
    pub(crate) fn give_back(mut self) {
        self.0 = None;
    }
}

impl Deref for Borrowed {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        self.0.as_ref().expect("held until it is given back")
    }
}

impl DerefMut for Borrowed {
    fn deref_mut(&mut self) -> &mut PgConnection {
        self.0.as_mut().expect("held until it is given back")
    }
}

impl Drop for Borrowed {
    fn drop(&mut self) {
        if let Some(connection) = &mut self.0 {
            connection.close_on_drop();
        }
    }
}
