# Architecture

## Modules

| File | Task |
|---|---|
| `src/endpoints.rs` | The allowlist. The only way to make an address |
| `src/auth.rs` | Keys, signatures, percent-encoding |
| `src/clock.rs` | Estimate of the venue clock |
| `src/limits.rs` | Request weight, 429, 418 |
| `src/rest.rs` | Sends a request once and decides what the answer means |
| `src/filters.rs` | Tick, step and notional rules |
| `src/models.rs` | Venue messages to gateway types |
| `src/ws/` | Connections, backoff, user data stream, depth stream |
| `src/book.rs` | Order book synchronisation as a pure state machine |
| `src/events.rs` | Bounded event channel that announces what it drops |
| `src/gateway.rs` | `ExchangeGateway`: joins the parts |
| `src/reconcile.rs` | Recovery for programs without an order engine |
| `mock/` | Mock venue with fault injection (a separate crate, used by tests and the demo) |
| `vendor/` | Unmodified copy of the gateway contract |

## Outcome of an order

`RestClient::send` is the only place that talks HTTP, and `judge` the only place that
interprets an answer.

| What happened | Outcome | Reason |
|---|---|---|
| Rule broken, deadline passed, rate limit, no connection | `NotSent` | No byte of the request was written |
| 4xx with a venue code, 403, 418, 429 | `Rejected` | The venue refused before execution |
| 4xx with -1000, -1001, -1006, -1007, -1008, -1016 | `OutcomeUnknown` | The documented text leaves the execution open |
| -2010 "Duplicate order sent" | `OutcomeUnknown` | An order with our id exists; ids are never reused, so it may be this one |
| 5xx, timeout, reset, unreadable answer, redirect | `OutcomeUnknown` | The documentation says so for 5xx; for the rest nothing is known |

**Why hyper instead of reqwest.** The contract demands that hidden retries are off, redirects
are not followed and no proxy from the environment is used. hyper's pooled client has one switch
for the first and does not have the other two at all. The price is some more code.
Idle connections are closed after 15 seconds, because a request on a connection that the server
has just closed ends as `OutcomeUnknown`.

## When is "not found" final?

The engine may send a lost order again only if `query` proves that the first one can never execute.
That needs two guarantees:

1. *The order cannot be accepted later.* `timestamp` + `recvWindow` gives this: the venue checks the window
   again just before it forwards the order to the matching engine.
2. *An accepted order is visible.* Here the documentation gives no number. `GET /api/v3/order`
   reads "Memory => Database", "some delay in the response is normal and expected", and after 10
   seconds without an answer from the matching engine the API says `-1007`, execution unknown.

Ten seconds is when the API stops waiting, not when the matching engine stops working. So
there is no documented bound, and `complete_up_to` is `None` by default. The effect: a lost request
stops that order until a person looks at it. Whoever accepts the risk can set
`assumed_visibility_lag`; the claim is then the lowest possible venue time at the moment of the question,
minus that lag. The name says that it is an assumption.

## Time

Signatures need the venue's time within `recvWindow`. `GET /api/v3/time` is measured with the
monotonic clock, so that changes of the system time do not matter. There are two readings: the likely time (half the
round trip added) signs requests, and the lowest possible time supports claims. A `-1021` answer discards
the reading; a read is then repeated once, an order is not.

`accept_before` is venue time by contract. If the machine's clock is wrong by more than the engine's accept
window, orders end as `NotSent` or as refused. They are never accepted late.

## User data stream

Listen keys no longer exist. Two methods on the WebSocket API replace them:

| Method | Key types |
|---|---|
| `userDataStream.subscribe` | Ed25519 only, because it needs `session.logon` |
| `userDataStream.subscribe.signature` | HMAC, RSA, Ed25519 |

The second one is used for every key. `subscribe` returns after the venue's confirmation, so a
snapshot taken later overlaps the stream.

Note that the two APIs sign differently: REST signs the percent-encoded query in the order
it is sent, the WebSocket API signs the sorted, unencoded parameters. Both are tested with the
documented vectors. The documentation's Ed25519 example shows an RSA-sized signature, so Ed25519 uses a vector from
RFC 8032 instead.

**Slow readers.** If the channel is full, the task does not wait. Waiting would stop the
reading, no ping would be answered, and the venue would disconnect. It drops events and delivers one
`GapDetected` as soon as there is room.

**Trade list.** `myTrades` accepts a time range of at most 24 hours but an id range without limit. So
the first page is found by time and the rest by id. The list names orders only by the venue's id;
the client id comes from a bounded map or from a query.

**Symbols.** The trait names orders by client id, the venue also wants the symbol. The symbol is
remembered before the order is sent. After a restart every configured symbol is asked, and "not found" needs an
answer from all of them.

## Order book

The documented procedure: buffer updates, fetch a snapshot, drop what it contains, check that
update ids are continuous. `BookSync` has no input or output, so a property test can lose, repeat
and reorder updates at random; a visible book must always equal the venue's book with the
same id. Two checks go beyond the documentation: a crossed book is discarded, and the
buffer is bounded.

A snapshot costs up to 250 weight, so repeated snapshots have their own backoff, which a reconnect does not reset.

## Backoff

Exponential, half of the wait fixed and half random, 30 seconds at most. It starts again from the beginning only
after 60 seconds of working. Otherwise a server that accepts and then drops would be called without a pause.

## Rate limits

The venue counts per IP address, so REST and the WebSocket API share one limiter. It never sleeps: it refuses and
says how long to wait, because only the caller knows whether an old order is still wanted.
It stops at 90 % of the limit, counts requests in flight, and trusts the venue's own count
(`X-MBX-USED-WEIGHT-1M`) over its own. `-1015` (too many orders) blocks only new orders, so cancels and queries keep
working. After 418 even an expired ban does not resume by itself.

## Keys

Keys have no `Display`, and `Debug` prints `[redacted]`. A test runs the connector with TRACE logs of all
libraries and searches for the keys. It found a real leak: tungstenite logs whole messages at TRACE level, and the
subscription contains the API key. The `log` crate's `max_level_debug` feature removes these lines at compile time.
The side effect: TRACE output of every library that uses `log` is gone in programs with this crate.
