# exchange-connector-rs

An async Rust connector to the **Binance Spot Testnet**: signed REST, a local order book, order
events, rate limits, and recovery after a broken connection. It cannot be pointed at the
production exchange.

## The problem

Sending an order is one HTTP request. The work is in what happens when something breaks:

- The request times out. Does the order exist? Sending it again may buy twice.
- The event stream drops for three seconds. Which fills were missed?
- One order book update is lost. The book still looks fine, but its prices are wrong.
- The exchange says "slow down". Whoever keeps asking gets the IP address banned.

This connector gives each of these cases a name and a tested answer. It implements the
`ExchangeGateway` trait of my order-execution-engine project, whose error types separate
"refused", "never sent" and "nobody knows".

## Quick start

Needs Rust (stable) and a C compiler. No keys, no network access to the exchange:

```console
git clone https://github.com/smartcontroltoday/exchange-connector-rs
cd exchange-connector-rs
cargo run --example demo
```

The demo runs the real connector against a mock exchange on your machine and breaks things.
Output of that command, shortened:

```text
2. The line breaks; meanwhile one order fills and the other is canceled
  event: Disconnected (connection lost: WebSocket protocol error: Connection reset without closing handshake)
  event: Reconnected
  what the events told:
  one: Some(New), booked 0
  two: Some(New), booked 0
  after reconciliation (2 orders, 2 fills were missing):
  one: Some(Filled), booked 0.002
  two: Some(Canceled), booked 0
3. The venue accepts an order, but its answer never arrives
  place: outcome unknown: no answer in 500ms
  requests sent: 1
  query: Found(OrderReport { ... status: New, ... })
4. An order book update gets lost
  book 1001 is live, best bid 49999.1, best ask 50001
  no valid book: updates 1002 to 1002 are missing
  book 1003 is live, best bid 49999.5, best ask 50001
```

Tests and lints, also offline:

```console
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

## Architecture

```mermaid
flowchart LR
    engine["Order engine<br/>(ExchangeGateway)"] <--> gateway[BinanceGateway]
    reader[Market data reader] <-- "Live / Syncing" --- book[BookFeed]
    gateway --> rest["RestClient<br/>sign, send once, judge"]
    gateway --> user["User data stream<br/>subscribe, reconnect"]
    book --> rest
    book --> depth["Depth stream<br/>reconnect"]
    rest --- limits["Rate limits and<br/>venue clock (shared)"]
    user --- limits
    rest --> allow{{"Host allowlist:<br/>testnet or loopback"}}
    user --> allow
    depth --> allow
    allow --> venue[("Spot Testnet")]
    allow --> mock[("Mock venue<br/>(tests, demo)")]
```

[ARCHITECTURE.md](ARCHITECTURE.md) explains the trade-offs.

## Use

```rust
let credentials = Credentials::from_env()?;
let config = GatewayConfig::new(vec![Symbol::new("BTCUSDT")?]);
let gateway = BinanceGateway::connect(Endpoints::testnet(), credentials, config).await?;

let mut events = gateway.subscribe().await?;      // live when this returns
match gateway.place(order).await {
    Ok(report) => {}                              // accepted
    Err(PlaceError::Rejected { .. }) => {}        // refused, does not exist
    Err(PlaceError::NotSent { .. }) => {}         // nothing left this machine
    Err(PlaceError::OutcomeUnknown { .. }) => {}  // query it, never just send again
}
```

## Design decisions

- **An order is sent at most once.** The HTTP client has retries switched off and does not follow
  redirects. In doubt the answer is `OutcomeUnknown`: timeouts, 5xx, broken answers, and
  the 4xx codes whose text leaves the execution open.
- **The exchange enforces the deadline.** `accept_before` becomes `timestamp` + `recvWindow`, so a
  delayed request is refused by the exchange itself.
- **"Not found" is not proof.** Binance publishes no limit for the delay of its order
  queries. By default the gateway makes no claim, and the engine stops that order for a human.
- **Every hole in the event stream is announced**: disconnects, unreadable messages, a
  reader that is too slow.
- **No book is better than a wrong book.** While the book is out of step, readers see `Syncing`
  with the reason, not the last known prices.
- **HTTP 418 (banned) halts everything** until a person lifts the halt.
- **Prices and quantities are decimals** and are never rounded silently. An order that breaks a tick, step
  or notional rule is refused before it is sent.
- **Production is refused by construction.** Addresses can only be made through an allowlist
  ([src/endpoints.rs](src/endpoints.rs)); tests cover look-alike hosts, redirects and WebSocket addresses.

## Run against the testnet

Create keys at <https://testnet.binance.vision> (HMAC or Ed25519; the money is not real), copy
`.env.example` to `.env`, fill it in, then:

```console
set -a; . ./.env; set +a
cargo run --example testnet
```

It places a limit order far from the market and cancels it, places a small marketable order, then
cuts its own event connection while orders change and recovers. It touches only its own
orders and leaves none open. From a run on 2027-01-01:

```text
update 12451067: 20 levels per side equal to a REST snapshot: true (attempt 1)
...
event: Disconnected
answer: Filled
known without reconciliation: Some(New)
event: Reconnected
recovered: 1 order changes, 1 fills
missed cancel: found
booked fills equal the trade list: true
missed fill: found
own orders still open: Ok(0)
```

## Known limitations

- Binance does not number user data events in a way that shows gaps. An event that the
  exchange silently fails to send is found only by reconciliation, so reconcile periodically too.
- `trades_since` covers the configured symbols only; `open_orders` covers the whole account.
- The testnet is wiped about once a month. Orders and trades from before are then gone.
- Limit and market orders only. No order lists, amendments, icebergs or stop orders.
- RSA keys are not supported. Ed25519 signing is tested against RFC 8032 and by verification, but
  the live run used an HMAC key.
- Rules that depend on the current average price are checked by the exchange, not locally.
- The mock exchange is not a matching engine; it models the protocol and its failures.

Educational software for a test network. Not financial advice.

## License

MIT
