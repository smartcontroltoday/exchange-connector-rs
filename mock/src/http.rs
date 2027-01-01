use std::{convert::Infallible, io, sync::Arc};

use aws_lc_rs::hmac;
use bytes::Bytes;
use http_body_util::Full;
use hyper::{Request, Response, body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use percent_encoding::percent_decode_str;
use serde_json::{Value, json};
use tokio::{net::TcpListener, task::JoinSet};

use crate::{API_KEY, Fault, SECRET_KEY, Seen, Shared, State, lock, venue::Refusal};

pub(crate) async fn serve(listener: TcpListener, state: State) {
    // Owned by this task, so that stopping the mock also closes the connections.
    let mut connections = JoinSet::new();
    while let Ok((stream, _)) = listener.accept().await {
        let state = Arc::clone(&state);
        connections.spawn(async move {
            let service = service_fn(move |request| answer(request, Arc::clone(&state)));
            // An error here is a closed connection, often on purpose.
            let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), service).await;
        });
        while connections.try_join_next().is_some() {}
    }
}

pub(crate) fn is_signed_by_the_key(payload: &str, signature: &str) -> bool {
    let bytes: Option<Vec<u8>> = (0..signature.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(signature.get(i..i + 2)?, 16).ok())
        .collect();
    let key = hmac::Key::new(hmac::HMAC_SHA256, SECRET_KEY.as_bytes());
    bytes.is_some_and(|bytes| hmac::verify(&key, payload.as_bytes(), &bytes).is_ok())
}

/// The documented check of `timestamp` and `recvWindow`.
pub(crate) fn check_time(
    now: i64,
    timestamp: Option<i64>,
    window: Option<i64>,
) -> Result<(), Refusal> {
    let window = window.unwrap_or(5000);
    let message = match timestamp {
        None => return Err((400, -1102, "Mandatory parameter 'timestamp' was not sent.".into())),
        Some(_) if window > 60_000 => "recvWindow cannot be greater than 60000.",
        Some(t) if t >= now + 1000 => {
            "Timestamp for this request was 1000ms ahead of the server's time."
        }
        Some(t) if now - t > window => "Timestamp for this request is outside of the recvWindow.",
        Some(_) => return Ok(()),
    };
    Err((400, -1021, message.into()))
}

async fn answer(
    request: Request<Incoming>,
    state: State,
) -> Result<Response<Full<Bytes>>, io::Error> {
    let method = request.method().to_string();
    let path = request.uri().path().to_owned();
    let query = request.uri().query().unwrap_or_default().to_owned();
    let key =
        request.headers().get("x-mbx-apikey").and_then(|v| v.to_str().ok().map(str::to_owned));
    let fault = {
        let mut shared = lock(&state);
        shared.seen.push(Seen {
            method: method.clone(),
            path: path.clone(),
            params: parse(&query),
        });
        let hit =
            shared.faults.iter().position(|(m, p, _)| *m == method && path.ends_with(p.as_str()));
        hit.and_then(|index| shared.faults.remove(index)).map(|(_, _, fault)| fault)
    };
    let process = || process(&mut lock(&state), &method, &path, &query, key.as_deref());
    let closed = || Err(io::Error::other("closed on purpose"));
    let weight = lock(&state).venue.used_weight;
    let build = |status: u16, body: String, header: Option<(&str, String)>| {
        let mut response = Response::builder()
            .status(status)
            .header("content-type", "application/json;charset=UTF-8")
            .header("x-mbx-used-weight-1m", weight);
        if let Some((name, value)) = header {
            response = response.header(name, value);
        }
        response.body(Full::new(Bytes::from(body))).map_err(io::Error::other)
    };
    match fault {
        None => {}
        Some(Fault::Delay(time)) => tokio::time::sleep(time).await,
        Some(Fault::Refuse { status, body, retry_after }) => {
            return build(status, body, retry_after.map(|s| ("retry-after", s.to_string())));
        }
        Some(Fault::Redirect(target)) => {
            return build(307, String::new(), Some(("location", target)));
        }
        Some(Fault::ProcessThenStatus(status)) => {
            let _ = process();
            return build(status, String::new(), None);
        }
        Some(Fault::ProcessThenGarbage) => {
            let body = process().unwrap_or_default().to_string();
            return build(200, body[..body.len() / 2].to_owned(), None);
        }
        Some(Fault::Close { processed }) => {
            if processed {
                let _ = process();
            }
            return closed();
        }
        Some(Fault::Hang { processed }) => {
            if processed {
                let _ = process();
            }
            std::future::pending::<Infallible>().await;
        }
    }
    match process() {
        Ok(value) => build(200, value.to_string(), None),
        Err((status, code, msg)) => {
            build(status, json!({"code": code, "msg": msg}).to_string(), None)
        }
    }
}

fn parse(query: &str) -> Vec<(String, String)> {
    let decode = |text: &str| percent_decode_str(text).decode_utf8_lossy().into_owned();
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(n, v)| (decode(n), decode(v)))
        .collect()
}

fn process(
    shared: &mut Shared,
    method: &str,
    path: &str,
    query: &str,
    key: Option<&str>,
) -> Result<Value, Refusal> {
    let venue = &mut shared.venue;
    let params = parse(query);
    match (method, path) {
        ("GET", "/api/v3/time") => return Ok(json!({"serverTime": venue.now()})),
        ("GET", "/api/v3/exchangeInfo") => return venue.exchange_info(&params),
        ("GET", "/api/v3/avgPrice") => return venue.average_price(&params),
        ("GET", "/api/v3/depth") => return venue.depth(&params),
        _ => {}
    }
    if key != Some(API_KEY) {
        return Err((401, -2015, "Invalid API-key, IP, or permissions for action.".into()));
    }
    // The signature covers the query string exactly as it was sent.
    let (payload, signature) = query.split_once("&signature=").unwrap_or((query, ""));
    if signature.contains('&') || !is_signed_by_the_key(payload, signature) {
        return Err((400, -1022, "Signature for this request is not valid.".into()));
    }
    let integer =
        |name: &str| params.iter().find(|(n, _)| n == name).and_then(|(_, v)| v.parse().ok());
    check_time(venue.now(), integer("timestamp"), integer("recvWindow"))?;
    match (method, path) {
        ("GET", "/api/v3/account") => Ok(venue.account()),
        ("POST", "/api/v3/order") => venue.place(&params),
        ("DELETE", "/api/v3/order") => venue.cancel(&params),
        ("GET", "/api/v3/order") => venue.query(&params),
        ("GET", "/api/v3/openOrders") => Ok(venue.open_orders()),
        ("GET", "/api/v3/myTrades") => venue.trades(&params),
        _ => Err((404, -1000, "no such path in the mock".into())),
    }
}
