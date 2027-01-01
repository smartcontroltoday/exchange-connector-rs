use std::{sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use thiserror::Error;
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
    tungstenite::{Error as Tungstenite, Message, http::HeaderMap, protocol::WebSocketConfig},
};

use crate::{
    endpoints::Origin,
    limits::{LimitError, RateLimiter},
    rest::{RestError, chain},
    tls,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// The venue sends a ping every 20 seconds, so two missed pings mean a dead link.
const SILENCE_LIMIT: Duration = Duration::from_secs(50);
const MAX_MESSAGE: usize = 16 * 1024 * 1024;

/// Why a WebSocket connection could not be opened or ended.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum WsError {
    #[error("connection failed: {0}")]
    Connect(String),
    #[error("handshake refused with HTTP {0}")]
    Handshake(u16),
    #[error("connection lost: {0}")]
    Lost(String),
    #[error("request refused: status {status}, code {code}: {message}")]
    Refused { status: u16, code: i64, message: String },
    #[error(transparent)]
    Limited(#[from] LimitError),
    #[error(transparent)]
    Rest(#[from] RestError),
}

impl WsError {
    /// Trying again cannot help: the key is not accepted, or requests are halted.
    pub(crate) fn is_final(&self) -> bool {
        let refusal = |status: u16| (400..500).contains(&status) && status != 429;
        match self {
            WsError::Refused { status, code, .. } => refusal(*status) && *code != -1021,
            WsError::Limited(LimitError::Halted)
            | WsError::Rest(RestError::Limited(LimitError::Halted)) => true,
            _ => false,
        }
    }
}

/// An open connection that carries JSON text messages.
#[derive(Debug)]
pub(crate) struct Connection {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let text = headers.get("retry-after")?.to_str().ok()?;
    text.trim().parse().ok().map(Duration::from_secs)
}

impl Connection {
    /// Connects once. Redirects are not followed: they end as [`WsError::Handshake`].
    pub(crate) async fn open(
        origin: &Origin,
        path: &str,
        limiter: &RateLimiter,
    ) -> Result<Self, WsError> {
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE))
            .max_frame_size(Some(MAX_MESSAGE));
        let connector = Connector::Rustls(Arc::new(tls::config()));
        let url = format!("{origin}{path}");
        let attempt = connect_async_tls_with_config(url, Some(config), true, Some(connector));
        match timeout(CONNECT_TIMEOUT, attempt).await {
            Ok(Ok((socket, _))) => Ok(Self { socket }),
            Ok(Err(Tungstenite::Http(response))) => {
                let status = response.status().as_u16();
                match status {
                    418 => limiter.banned(retry_after(response.headers())),
                    429 => limiter.too_many_requests(retry_after(response.headers()), false),
                    _ => {}
                }
                Err(WsError::Handshake(status))
            }
            Ok(Err(error)) => Err(WsError::Connect(chain(&error))),
            Err(_) => Err(WsError::Connect(format!("no answer in {CONNECT_TIMEOUT:?}"))),
        }
    }

    pub(crate) async fn send(&mut self, text: String) -> Result<(), WsError> {
        let sent = timeout(CONNECT_TIMEOUT, self.socket.send(Message::text(text))).await;
        match sent {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(WsError::Lost(chain(&error))),
            Err(_) => Err(WsError::Lost("sending takes too long".into())),
        }
    }

    /// The next text message. Cancel safe. Pings are answered by the library.
    pub(crate) async fn next(&mut self) -> Result<String, WsError> {
        loop {
            match timeout(SILENCE_LIMIT, self.socket.next()).await {
                Err(_) => return Err(WsError::Lost(format!("silence for {SILENCE_LIMIT:?}"))),
                Ok(None) => return Err(WsError::Lost("closed".into())),
                Ok(Some(Err(error))) => return Err(WsError::Lost(chain(&error))),
                Ok(Some(Ok(Message::Text(text)))) => return Ok(text.as_str().to_owned()),
                Ok(Some(Ok(Message::Close(frame)))) => {
                    let why = frame.map_or_else(String::new, |f| f.to_string());
                    return Err(WsError::Lost(
                        format!("closed by the venue {why}").trim_end().into(),
                    ));
                }
                // Binary messages exist only in SBE sessions, which are not used.
                Ok(Some(Ok(_))) => {}
            }
        }
    }
}
