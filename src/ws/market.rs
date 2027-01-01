//! Keeps an order book in step with the diff depth stream.

use std::{sync::Arc, time::Duration};

use execution_gateway::Symbol;
use tokio::{sync::watch, task::JoinHandle, time::sleep};
use tracing::{info, warn};

use super::{Backoff, BackoffPolicy, Connection, WsError};
use crate::{
    auth::encode,
    book::{BookSync, OrderBook, Step},
    limits::LimitError,
    models::{DepthSnapshot, DepthUpdate, Level},
    rest::{RestClient, RestError},
};

/// The best levels of a valid book.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookView {
    /// Id of the last update in the book.
    pub last_update_id: u64,
    /// Best bid first.
    pub bids: Vec<Level>,
    /// Best ask first.
    pub asks: Vec<Level>,
}

/// What is known about the book right now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BookState {
    /// There is no reliable book, for example after a disconnect. The text says why.
    Syncing(String),
    /// The book equals the venue's book at `last_update_id`.
    Live(Arc<BookView>),
}

/// Settings of a [`BookFeed`].
#[derive(Debug, Clone)]
pub struct BookConfig {
    /// Levels per side in the snapshot, at most 5000.
    pub snapshot_levels: u16,
    /// Levels per side in each [`BookView`].
    pub view_levels: usize,
    /// Waits between connection attempts and between snapshots.
    pub backoff: BackoffPolicy,
}

impl Default for BookConfig {
    fn default() -> Self {
        Self { snapshot_levels: 1000, view_levels: 20, backoff: BackoffPolicy::default() }
    }
}

/// A background task that maintains the book of one symbol. Dropping it stops the task.
#[derive(Debug)]
pub struct BookFeed {
    state: watch::Receiver<BookState>,
    task: JoinHandle<()>,
}

impl BookFeed {
    /// Starts the task. Needs a tokio runtime.
    #[must_use]
    pub fn start(client: RestClient, symbol: Symbol, config: BookConfig) -> Self {
        let (sender, state) = watch::channel(BookState::Syncing("starting".into()));
        let task = tokio::spawn(async move {
            let worker = Worker { client, symbol, config, sender };
            worker.run().await;
        });
        Self { state, task }
    }

    /// A receiver that always holds the latest state; states in between may be skipped.
    #[must_use]
    pub fn watch(&self) -> watch::Receiver<BookState> {
        self.state.clone()
    }
}

impl Drop for BookFeed {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Worker {
    client: RestClient,
    symbol: Symbol,
    config: BookConfig,
    sender: watch::Sender<BookState>,
}

impl Worker {
    async fn run(self) {
        let mut reconnect = Backoff::new(self.config.backoff);
        // Separate and not reset by a reconnect: a snapshot costs much request weight.
        let mut snapshots = Backoff::first_is_free(self.config.backoff);
        loop {
            let error = self.session(&mut reconnect, &mut snapshots).await;
            // Readers must not see the old book while the link is down.
            self.sender.send_replace(BookState::Syncing(error.to_string()));
            if error.is_final() {
                warn!(symbol = %self.symbol, %error, "order book feed stopped");
                return;
            }
            let wait = reconnect.next();
            warn!(symbol = %self.symbol, %error, ?wait, "market data lost, reconnecting");
            sleep(wait).await;
        }
    }

    /// One connection. Returns why it ended.
    async fn session(&self, reconnect: &mut Backoff, snapshots: &mut Backoff) -> WsError {
        let shared = &self.client.shared;
        if self.client.is_halted() {
            return LimitError::Halted.into();
        }
        let name = encode(&self.symbol.as_str().to_lowercase());
        let path = format!("/ws/{name}@depth@100ms");
        let opened = Connection::open(&shared.endpoints.stream, &path, &shared.limiter).await;
        let mut connection = match opened {
            Ok(connection) => connection,
            Err(error) => return error,
        };
        reconnect.works();
        let mut sync = BookSync::default();
        let snapshot = self.snapshot(Duration::ZERO);
        tokio::pin!(snapshot);
        let mut fetching = false;
        loop {
            let step = tokio::select! {
                text = connection.next() => match text.and_then(|text| self.read(&text)) {
                    Ok(Some(update)) => sync.on_update(update),
                    Ok(None) => continue,
                    Err(error) => return error,
                },
                result = &mut snapshot, if fetching => {
                    fetching = false;
                    match result {
                        Ok(snapshot) => sync.on_snapshot(snapshot),
                        Err(RestError::Limited(LimitError::Halted)) => {
                            return LimitError::Halted.into();
                        }
                        Err(error) => Step::NeedSnapshot(error.to_string()),
                    }
                }
            };
            match step {
                Step::Nothing => {}
                Step::Changed => self.publish(&sync, snapshots),
                Step::NeedSnapshot(why) => {
                    info!(symbol = %self.symbol, why, "order book needs a snapshot");
                    self.sender.send_replace(BookState::Syncing(why));
                    if !fetching {
                        snapshot.set(self.snapshot(snapshots.next()));
                        fetching = true;
                    }
                }
            }
        }
    }

    async fn snapshot(&self, wait: Duration) -> Result<DepthSnapshot, RestError> {
        sleep(wait).await;
        self.client.depth(&self.symbol, self.config.snapshot_levels).await
    }

    fn read(&self, text: &str) -> Result<Option<DepthUpdate>, WsError> {
        #[derive(serde::Deserialize)]
        struct Kind {
            e: String,
        }
        // An unreadable message may have been an update, so the connection starts over.
        let lost = |error: serde_json::Error| WsError::Lost(format!("unreadable message: {error}"));
        match serde_json::from_str::<Kind>(text).map_err(lost)?.e.as_str() {
            "depthUpdate" => {
                let update: DepthUpdate = serde_json::from_str(text).map_err(lost)?;
                if update.symbol != self.symbol.as_str() {
                    return Err(WsError::Lost(format!("update for {}", update.symbol)));
                }
                Ok(Some(update))
            }
            "serverShutdown" => Err(WsError::Lost("serverShutdown".into())),
            _ => Ok(None),
        }
    }

    fn publish(&self, sync: &BookSync, snapshots: &mut Backoff) {
        let Some(book) = sync.book() else { return };
        if !matches!(*self.sender.borrow(), BookState::Live(_)) {
            info!(symbol = %self.symbol, id = book.last_update_id(), "order book is live");
            snapshots.works();
        }
        self.sender.send_replace(BookState::Live(Arc::new(view(book, self.config.view_levels))));
    }
}

fn view(book: &OrderBook, levels: usize) -> BookView {
    BookView {
        last_update_id: book.last_update_id(),
        bids: book.bids().take(levels).collect(),
        asks: book.asks().take(levels).collect(),
    }
}
