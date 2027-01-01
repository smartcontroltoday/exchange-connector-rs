# Changelog

## 0.1.0

- Signed REST for the Binance Spot Testnet: clock sync, account, place, cancel, query, trades.
- Order book from snapshot and diff stream with resync by update id.
- User data stream through the WebSocket API, with reconnect and gap events.
- `BinanceGateway`, an implementation of `ExchangeGateway`.
- Rate limits from used-weight headers, 429 with `Retry-After`, halt on 418.
- Mock venue with fault injection, offline demo, live testnet example.
