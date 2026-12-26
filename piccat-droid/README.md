# Piccat Droid

<!-- cspell: ignore backtrader freqtrade hummingbot zipline -->

The algorithmic trader.

## Overview

Piccat Droid is an algorithmic trading service. It trades a security with an algorithm written in [Stak Scheme](https://github.com/raviqqe/stak) through Piccat.

## Constraints

- One security per service instance
- One service instance per security in an account, and no other client trading the security in the account, since Piccat Droid treats the whole position of the security in the account as its own
- Static algorithms built into the binary, which never change after deployment
- Cash account only: whole shares, no short selling, and market orders

## Architecture

```mermaid
graph TD
  main["main.rs<br/>(wiring & configuration)"]
  trader["Trader<br/>(polling, execution & risk limits)"]
  algorithm["SchemeAlgorithm<br/>(Stak Scheme engine)"]
  program["Algorithm programs<br/>(src/static_algorithm/*.scm)"]
  piccat[Piccat]

  main --> trader
  trader --> algorithm
  algorithm --> program
  trader --> piccat
```

The design follows the separation in [the algorithm framework of LEAN](https://www.quantconnect.com/docs/v2/writing-algorithms/algorithm-framework/overview): algorithms only decide target positions, and Piccat Droid executes orders to reach them under risk limits.

## Execution model

Trading frameworks run algorithms on different triggers.

| Trigger                      | Examples                                                                                                                                                                                                                                                                            | Suitable for            |
| ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------- |
| Completed bars               | [Backtrader](https://backtrader.readthedocs.io/en/latest/user-guide/brokers/brokers.html), [Freqtrade](https://www.freqtrade.io/en/stable/configuration/) (`process_only_new_candles`), and [NautilusTrader](https://nautilustrader.io/docs/latest/concepts/strategies/) (`on_bar`) | Signals from bars       |
| Calendar and clock schedules | [LEAN](https://www.quantconnect.com/docs/v2/writing-algorithms/scheduled-events) (scheduled events) and Zipline (`schedule_function`)                                                                                                                                               | Periodic rebalancing    |
| Clock ticks and order fills  | [Hummingbot](https://hummingbot.org/blog/strategy-guide-grid-strike/) (grid executors and market making)                                                                                                                                                                            | Grids and market making |

Piccat Droid runs an algorithm at most once for the latest completed bar with trades. It skips the algorithm while an order is pending or the service is cooling down.

- Piccat Droid checks its pending order on every poll, even when no new bar is available. Piccat does not stream bars yet, so Piccat Droid polls for the latest bar when it can run the algorithm.
- Piccat aligns bars to UTC. Periodic execution, such as daily rebalancing, is a matter of choosing a bar interval.
- Runs are deterministic functions of bars and portfolios. Live trading and backtests share the same semantics, while scheduled events fire at different times in each of them.
- Piccat completes a bar only when a trade lands in a later bucket. So algorithms do not run while markets are closed.
- When Piccat completes a bar after a gap, such as one while markets are closed, it also completes carry-forward bars for the empty buckets in between. They have no trades, and their prices are the last closing price. Piccat Droid does not run algorithms on carry-forward bars, but algorithms still receive them as recent bars.
- After a gap, Piccat Droid runs an algorithm only on the latest bar rather than replaying missed bars.

Grids and market making need resting limit orders, fill events, and states per price level. They are out of scope for now.

## Algorithms

Algorithms are Scheme programs in [`src/static_algorithm`](https://github.com/raviqqe/piccat/tree/main/piccat-droid/src/static_algorithm) compiled into bytecode at build time. A program imports the `(stak rust)` library to access the following procedures.

### Inputs

| Procedure                 | Description                                             |
| ------------------------- | ------------------------------------------------------- |
| `(bar-count)`             | Number of completed bars up to the `--bar-count` option |
| `(bar-opened-at index)`   | Opening time of a bar in seconds since the Unix epoch   |
| `(bar-open index)`        | Opening price of a bar                                  |
| `(bar-high index)`        | Highest price of a bar                                  |
| `(bar-low index)`         | Lowest price of a bar                                   |
| `(bar-close index)`       | Closing price of a bar                                  |
| `(bar-volume index)`      | Traded volume of a bar                                  |
| `(bar-trade-count index)` | Number of trades in a bar                               |
| `(bar-interval)`          | Bar interval in seconds                                 |
| `(position-quantity)`     | Quantity of a current position                          |
| `(position-average-cost)` | Average cost per share of a current position            |
| `(cash)`                  | Cash balance in the currency of a security              |

Bars are indexed from `0` for the oldest one to `(- (bar-count) 1)` for the latest one. An index out of range fails a run.

### Decimals

The price procedures above return Scheme numbers in double precision. Use the following procedures to calculate with decimal closing prices. Decimal values are opaque to Scheme.

| Procedure                   | Description                                    |
| --------------------------- | ---------------------------------------------- |
| `(bar-close-decimal index)` | Original decimal closing price of a bar        |
| `(decimal+ x y)`            | Sum of two decimals                            |
| `(decimal- x y)`            | Difference of two decimals                     |
| `(decimal* x y)`            | Product of two decimals                        |
| `(decimal/ x y)`            | Quotient of two decimals                       |
| `(decimal>? x y)`           | Whether the first decimal exceeds the second   |
| `(decimal-mean values)`     | Arithmetic mean of a nonempty list of decimals |
| `(decimal->string value)`   | Decimal text without trailing fractional zeros |

Decimals have a 96-bit coefficient and up to 28 fractional digits. Addition, subtraction and multiplication require an exact result. Division rounds to the available decimal precision. Invalid arguments, division by zero and results outside the supported range fail a run.

The mean includes every value in the list. Comparisons use its exact sum and count, so two means can compare differently even when they print the same value. Formatting, arithmetic and nested means use the rounded decimal value of a mean.

### Outputs

| Procedure                                   | Description                                       |
| ------------------------------------------- | ------------------------------------------------- |
| `(set-target-position! quantity rationale)` | Sets a target position in shares with a rationale |
| `(log! message)`                            | Logs a message                                    |

The procedures only record outputs, and Piccat Droid applies them after a run succeeds. So a failed run has no effect, and the same program can run against historical bars.

If a program does not set any target position, Piccat Droid keeps a current position. If it sets target positions more than once, the last one wins.

### Execution

After a run, Piccat Droid:

1. Rejects negative or fractional target positions and any order for a fractional number of shares.
2. Validates buy orders against risk limits of `--max-position-size` and `--min-cash-reserve` shared with Piccat Agent. Piccat Droid values a security at its latest closing price and the other positions at their cost bases.
3. Submits a market order with the day time in force for a difference between target and current positions. Its rationale is `<algorithm>: <rationale>`.

A current position combines positions of all contracts with the same symbol and currency as a security, since brokers can report positions under contracts of listing exchanges, such as `NASDAQ`, rather than of `--contract-id`, such as `SMART`.

Piccat Droid does not run an algorithm while its last order is pending, which includes an order that Piccat does not find. If an order is pending for `--order-timeout`, Piccat Droid cancels it and keeps it pending until Piccat reports its result or another `--order-timeout` passes. While cancelling an order, Piccat Droid retries the cancellation on later polls if the previous attempt failed for reasons other than the order not being found or already completed. Then, it resumes trading from a current portfolio. If an order submission fails or an order times out, Piccat Droid does not run an algorithm for `--submission-cooldown` either, which doubles on every consecutive failure or timeout up to `--max-submission-cooldown` until an order concludes before its timeout.

## Configuration

Run `piccat-droid --help` for the options. Every option can also be set by an environment variable, such as `PICCAT_ENDPOINT` for `--piccat-endpoint`. The required ones are:

- `--piccat-account`: Piccat account
- `--algorithm`: name of a static algorithm, such as `moving_average_crossover`
- `--contract-id`: contract ID of a security

## Limitations

- Bars are available only since market data subscriptions. So algorithms need to warm up for as many bars as they need.
- Piccat Droid keeps its pending order only in memory. A pending order at a restart can lead to a duplicate order.
- Interactive Brokers holds market orders submitted outside regular trading hours until markets open. Piccat Droid cancels them after `--order-timeout` instead.
- Order submission failures are ambiguous, such as on timeouts and connection resets, since brokers might have accepted orders. Piccat Droid only waits for a cooldown after a failure, so it can submit a duplicate order if a portfolio does not reflect an accepted order by then.
- Uncaught errors in Scheme programs are printed to the standard error output by Stak, and runs fail with halts.

Missing inputs from Piccat are listed as TODO comments in [`broker.proto`](https://github.com/raviqqe/piccat/blob/main/piccat/proto/piccat/v1/broker.proto).

## Future work

- Dynamic algorithms: AI agents write algorithms in Scheme, Piccat Droid compiles them at runtime, and they are backtested against historical bars before deployment.
- Grid trading: outputs of limit orders and cancellations, and runs on order fills.
