//! A WebSocket relay on this machine that can cut the line to the testnet, like a
//! network failure would. The connector allows loopback addresses, so it needs no test hook.

use std::net::SocketAddr;

use futures_util::{SinkExt, StreamExt};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
};
use tokio_tungstenite::{accept_async, connect_async};

const TARGET: &str = "wss://ws-api.testnet.binance.vision/ws-api/v3";

pub struct Relay {
    pub address: SocketAddr,
    up: watch::Sender<bool>,
}

impl Relay {
    pub async fn start() -> std::io::Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let address = listener.local_addr()?;
        let (up, line) = watch::channel(true);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                if *line.borrow() {
                    tokio::spawn(pass(stream, line.clone()));
                }
            }
        });
        Ok(Self { address, up })
    }

    /// `false` breaks all connections and refuses new ones.
    pub fn set_up(&self, up: bool) {
        self.up.send_replace(up);
    }
}

async fn pass(stream: TcpStream, mut line: watch::Receiver<bool>) {
    let Ok(near) = accept_async(stream).await else { return };
    let Ok((far, _)) = connect_async(TARGET).await else { return };
    let (mut to_near, mut from_near) = near.split();
    let (mut to_far, mut from_far) = far.split();
    let mut cut = std::pin::pin!(async { line.wait_for(|up| !up).await.map(|_| ()) });
    loop {
        tokio::select! {
            _ = &mut cut => return,
            Some(Ok(message)) = from_near.next() => {
                if to_far.send(message).await.is_err() { return }
            }
            Some(Ok(message)) = from_far.next() => {
                if to_near.send(message).await.is_err() { return }
            }
            else => return,
        }
    }
}
