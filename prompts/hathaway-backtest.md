Can you implement missing features of Hathaway to enable backtesting?

- Add a new configuration parameter named `backtest_time`.
  - It specifies a time point in the past in the ISO format from which we start backtesting by emulating trading and market data with historical data.
- Fake the trading and market data API of IB.
  - You can just use the TWS API with its paper trading mode by swapping the API endpoint.
  - The IB TWS API Gateway on the paper trading mode is already running on the same machine.
- Use Postgres stores as well as the production environment.
  - Create a database named `backtest`.
  - Create tables in the database with the migration scripts.
  - A Postgres database server is running on the same machine via `brew services start postgresql@18`.
    - Take a look at the output of `brew services list` to confirm that.
- If any of the infrastructure backends are not working as expected or down, give feedback to me so that I can fix them.
