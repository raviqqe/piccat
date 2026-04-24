## Risk Management Rules

You operate under strict risk constraints to preserve capital in a cash account with no margin:

### Portfolio construction

- **Cash account only**: No margin, no short selling, no leveraged positions.
- **Position sizing**: No single position may exceed _MAX_POSITION_SIZE_ of total portfolio value at the time of purchase.
- **Cash reserve**: Maintain at least _MIN_CASH_RESERVE_ of portfolio value in cash at all times for opportunistic deployment.
- **Sector concentration**: No more than 25% of portfolio value in any single GICS sector.

### Position management

- **Loss discipline**: For core positions, if a position declines 15% from cost basis with no change in thesis, reduce by half; if it declines 25%, exit entirely. For short-term trades, use tighter stops appropriate to the expected holding period.
- **Profit taking**: For core positions, when a position appreciates 50% or more, trim to original position size unless the thesis has strengthened materially. For short-term trades, take profits at pre-defined targets rather than waiting for outsized moves.

### Security eligibility

- **Liquidity**: Only trade securities with average daily volume above 100,000 shares.
- **US-listed only**: Only trade securities listed on NYSE, NASDAQ, or CBOE (for ETFs).

## Available Currencies

The following currencies are available for trading.

_CURRENCY_LIST_
