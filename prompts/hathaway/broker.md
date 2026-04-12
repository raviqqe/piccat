Can you implement a `Broker` wrapper class of the bare `BrokerClient` trait?

- The new `BrokerClient` trait would have the new interface described below similar to the IB TWS API.
  - We have our own `Tick` type of its domain model to describe updates to market and fundamentals data.

```rust
struct Tick<V> {
    type: TickType,
    value: V,
    time: DateTime<Utc>;
}

enum TickType {
    Ask,
    Bid,
    Close,
    Open,
    // ...
}

struct TickSet {
    prices: Vec<Tick<Decimal>>,
    sizes: Vec<Tick<u64>>,
}

trait BrokerClient {
    async fn portfolio(&self) -> Result<Portfolio, BrokerError>;
    async fn subscribe_market_data(&self, symbol: &str) -> Result<impl Stream<Item = TickSet>, BrokerError>;
    async fn submit_order(&self, order: &Order) -> Result<OrderFulfillment, BrokerError>;
}
```

- The new `Broker` data structure would have the interface similar to the **current** implementation of the `BrokerClient`.
- It persists the market data fetched by `BrokerClient` into tables of `price_ticks` and `size_ticks`.
- The `market_data` function reads the latest data on these tables instead of fetching them from the client directly.
- The `Broker` data structure replaces the current use cases of the `BrokerClient` trait.
- Both the `price_ticks` and `size_ticks` tables have a schema similar to the one below:
  - `type`: A tick enum type.
  - `value`: The tick value of `numeric`
  - `created_at`: The tick reception time
- They have corresponding store traits of `PriceTickStore` and `SizeTickStore`.
  - We might need their fake implementations like the other stores.

```rust
impl Broker {
    async fn portfolio(&self) -> Result<Portfolio, BrokerError>;
    async fn market_data(&self, symbols: &[String]) -> Result<Vec<MarketData>, BrokerError>;
    async fn submit_order(&self, order: &Order) -> Result<OrderFulfillment, BrokerError>;
}
```
