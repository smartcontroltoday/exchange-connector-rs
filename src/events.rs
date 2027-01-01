//! Delivers gateway events to one reader without ever losing one silently.

use chrono::Utc;
use execution_gateway::GatewayEvent;
use tokio::sync::mpsc::{Sender, error::TrySendError};

/// The reading side is gone.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ReaderGone;

/// A bounded channel whose writer never waits.
///
/// Waiting would stop the reading of the WebSocket, and the venue would then
/// close the connection. So if the reader is too slow, events are dropped and replaced
/// by one `GapDetected`, which is delivered as soon as there is room.
#[derive(Debug)]
pub(crate) struct EventSink {
    sender: Sender<GatewayEvent>,
    /// The last link event that did not fit.
    link: Option<GatewayEvent>,
    gap: Option<GatewayEvent>,
}

impl EventSink {
    pub(crate) fn new(sender: Sender<GatewayEvent>) -> Self {
        Self { sender, link: None, gap: None }
    }

    pub(crate) fn push(&mut self, event: GatewayEvent) -> Result<(), ReaderGone> {
        self.flush()?;
        if self.has_waiting() {
            self.postpone(event);
            return Ok(());
        }
        match self.sender.try_send(event) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(event)) => {
                self.postpone(event);
                Ok(())
            }
            Err(TrySendError::Closed(_)) => Err(ReaderGone),
        }
    }

    /// Whether something waits for room in the channel.
    pub(crate) fn has_waiting(&self) -> bool {
        self.link.is_some() || self.gap.is_some()
    }

    /// Resolves when there is room or the reader is gone; then call [`flush`](Self::flush).
    pub(crate) async fn room(&self) {
        // The permit is returned at once; this task is the only writer.
        let _ = self.sender.reserve().await;
    }

    pub(crate) async fn reader_gone(&self) {
        self.sender.closed().await;
    }

    pub(crate) fn flush(&mut self) -> Result<(), ReaderGone> {
        for slot in [&mut self.link, &mut self.gap] {
            if let Some(event) = slot.take() {
                match self.sender.try_send(event) {
                    Ok(()) => {}
                    Err(TrySendError::Full(event)) => {
                        *slot = Some(event);
                        return Ok(());
                    }
                    Err(TrySendError::Closed(_)) => return Err(ReaderGone),
                }
            }
        }
        Ok(())
    }

    fn postpone(&mut self, event: GatewayEvent) {
        match event {
            GatewayEvent::Disconnected { .. } | GatewayEvent::Reconnected { .. } => {
                self.link = Some(event);
            }
            GatewayEvent::GapDetected { .. } => self.gap = Some(event),
            GatewayEvent::Order(_) | GatewayEvent::Fill(_) => {
                let reason = "the reader is too slow, events were dropped".to_owned();
                self.gap = Some(GatewayEvent::GapDetected { at: Utc::now(), reason });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use execution_gateway::{
        ClientOrderId, OrderReport, Symbol, VenueOrderId, VenueOrderStatus, event_channel,
    };
    use rust_decimal::Decimal;

    use super::*;

    fn order(n: u32) -> GatewayEvent {
        GatewayEvent::Order(OrderReport {
            client_order_id: ClientOrderId::new(n.to_string()).unwrap(),
            venue_order_id: VenueOrderId::new("1").unwrap(),
            symbol: Symbol::new("X").unwrap(),
            status: VenueOrderStatus::New,
            filled_quantity: Decimal::ZERO,
            at: Utc::now(),
            reason: None,
        })
    }

    #[tokio::test]
    async fn dropped_events_are_announced_as_a_gap() {
        let (sender, mut stream) = event_channel(2);
        let mut sink = EventSink::new(sender);
        for n in 0..5 {
            sink.push(order(n)).unwrap();
        }
        assert!(sink.has_waiting());
        assert!(matches!(stream.recv().await, Some(GatewayEvent::Order(_))));
        sink.room().await;
        sink.flush().unwrap();
        assert!(!sink.has_waiting());
        assert!(matches!(stream.recv().await, Some(GatewayEvent::Order(_))));
        assert!(matches!(stream.recv().await, Some(GatewayEvent::GapDetected { .. })));
        drop(stream);
        assert_eq!(sink.push(order(9)), Err(ReaderGone));
    }

    #[tokio::test]
    async fn link_changes_survive_a_full_channel() {
        let (sender, mut stream) = event_channel(1);
        let mut sink = EventSink::new(sender);
        sink.push(order(0)).unwrap();
        sink.push(GatewayEvent::Disconnected { at: Utc::now(), reason: "x".into() }).unwrap();
        sink.push(order(1)).unwrap();
        sink.push(GatewayEvent::Reconnected { at: Utc::now() }).unwrap();
        let mut seen = Vec::new();
        for _ in 0..3 {
            seen.push(stream.recv().await.unwrap());
            sink.flush().unwrap();
        }
        assert!(matches!(
            &seen[..],
            [
                GatewayEvent::Order(_),
                GatewayEvent::Reconnected { .. },
                GatewayEvent::GapDetected { .. }
            ]
        ));
    }
}
