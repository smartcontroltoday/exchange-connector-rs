use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::JoinSet,
};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{ErrorResponse, Request, Response},
    },
};

use crate::{
    API_KEY, Door, Seen, State,
    http::{check_time, is_signed_by_the_key},
    lock,
    venue::Listener,
};

pub(crate) async fn serve(listener: TcpListener, state: State) {
    let mut connections = JoinSet::new();
    while let Ok((stream, _)) = listener.accept().await {
        connections.spawn(connection(stream, Arc::clone(&state)));
        while connections.try_join_next().is_some() {}
    }
}

async fn connection(stream: TcpStream, state: State) {
    let door = lock(&state).door.clone();
    if door == Door::Shut {
        return;
    }
    let mut path = String::new();
    let check = |request: &Request, response: Response| -> Result<Response, ErrorResponse> {
        path = request.uri().path().to_owned();
        let Door::Status(status, header) = &door else { return Ok(response) };
        let mut refusal = ErrorResponse::new(None);
        *refusal.status_mut() = (*status).try_into().expect("a valid status");
        if let Some((name, value)) = header {
            refusal.headers_mut().insert(*name, value.parse().expect("a valid header"));
        }
        Err(refusal)
    };
    let Ok(mut socket) = accept_hdr_async(stream, check).await else { return };
    let (sender, mut events) = mpsc::unbounded_channel();
    // Kept until a subscription takes it; the channel stays open until then.
    let mut sender = Some(sender);
    if let Some(name) = path.strip_prefix("/ws/") {
        let symbol = name.split('@').next().unwrap_or_default().to_uppercase();
        if let Some(sender) = sender.take() {
            lock(&state).venue.listeners.push(Listener { symbol: Some(symbol), sender });
        }
    }
    loop {
        tokio::select! {
            event = events.recv() => match event {
                Some(text) => {
                    if socket.send(Message::text(text)).await.is_err() {
                        return;
                    }
                }
                None => return, // severed: the socket is dropped without a closing handshake
            },
            message = socket.next() => match message {
                Some(Ok(Message::Text(text))) => {
                    let (answer, subscribed) = request(&state, text.as_str());
                    if socket.send(Message::text(answer.to_string())).await.is_err() {
                        return;
                    }
                    if subscribed && let Some(sender) = sender.take() {
                        lock(&state).venue.listeners.push(Listener { symbol: None, sender });
                    }
                }
                Some(Ok(_)) => {}
                _ => return,
            }
        }
    }
}

/// The answer, and whether a subscription starts.
fn request(state: &State, text: &str) -> (Value, bool) {
    let request: Value = serde_json::from_str(text).unwrap_or_default();
    let params = request["params"].as_object().cloned().unwrap_or_default();
    let plain = |value: &Value| value.as_str().map_or_else(|| value.to_string(), str::to_owned);
    let mut shared = lock(state);
    shared.seen.push(Seen {
        method: "WS".into(),
        path: plain(&request["method"]),
        params: params.iter().map(|(n, v)| (n.clone(), plain(v))).collect(),
    });
    let limits = json!([{"rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1,
        "limit": shared.venue.weight_limit, "count": shared.venue.used_weight}]);
    let refuse = |status: u16, error: Value| {
        (
            json!({"id": request["id"], "status": status, "error": error, "rateLimits": limits}),
            false,
        )
    };
    if let Some((status, error)) = shared.subscribe_errors.pop_front() {
        return refuse(status, error);
    }
    if request["method"] != "userDataStream.subscribe.signature" {
        return refuse(400, json!({"code": -1020, "msg": "This operation is not supported."}));
    }
    // serde_json keeps object keys sorted, which is the order the venue signs them in.
    let payload: Vec<String> = params
        .iter()
        .filter(|(name, _)| *name != "signature")
        .map(|(name, value)| format!("{name}={}", plain(value)))
        .collect();
    let signature = params.get("signature").map(plain).unwrap_or_default();
    if params.get("apiKey").and_then(Value::as_str) != Some(API_KEY) {
        let msg = "Invalid API-key, IP, or permissions for action.";
        return refuse(401, json!({"code": -2015, "msg": msg}));
    }
    if !is_signed_by_the_key(&payload.join("&"), &signature) {
        return refuse(
            400,
            json!({"code": -1022, "msg": "Signature for this request is not valid."}),
        );
    }
    let integer = |name: &str| params.get(name).and_then(Value::as_i64);
    if let Err((status, code, msg)) =
        check_time(shared.venue.now(), integer("timestamp"), integer("recvWindow"))
    {
        return refuse(status, json!({"code": code, "msg": msg}));
    }
    let answer = json!({"id": request["id"], "status": 200, "result": {"subscriptionId": 0},
        "rateLimits": limits});
    (answer, true)
}
