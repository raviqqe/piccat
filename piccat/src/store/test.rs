/// Values of security types, last trading days, strikes, rights, multipliers, and trading classes
/// that no contract can have.
pub const INVALID_CONTRACT_TERMS: &[&str] = &[
    "'etf', null, null, null, null, null",
    "'stock', '2026-12-18', null, null, null, null",
    "'stock', null, '300', null, null, null",
    "'stock', null, null, 'call', null, null",
    "'stock', null, null, null, '100', null",
    "'stock', null, null, null, null, 'AAPL'",
    "'future', null, null, null, '50', 'ES'",
    "'future', '2026-12-18', '300', null, '50', 'ES'",
    "'future', '2026-12-18', null, 'call', '50', 'ES'",
    "'future', '2026-12-18', null, null, null, 'ES'",
    "'future', '2026-12-18', null, null, '0', 'ES'",
    "'future', '2026-12-18', null, null, '-50', 'ES'",
    "'future', '2026-12-18', null, null, '50', null",
    "'future', '2026-12-18', null, null, '50', ''",
    "'option', null, '300', 'call', '100', 'AAPL'",
    "'option', '2026-12-18', null, 'call', '100', 'AAPL'",
    "'option', '2026-12-18', '0', 'call', '100', 'AAPL'",
    "'option', '2026-12-18', '-300', 'call', '100', 'AAPL'",
    "'option', '2026-12-18', '300', null, '100', 'AAPL'",
    "'option', '2026-12-18', '300', 'C', '100', 'AAPL'",
    "'option', '2026-12-18', '300', 'call', null, 'AAPL'",
    "'option', '2026-12-18', '300', 'call', '0', 'AAPL'",
    "'option', '2026-12-18', '300', 'call', '-100', 'AAPL'",
    "'option', '2026-12-18', '300', 'call', '100', null",
    "'option', '2026-12-18', '300', 'call', '100', ''",
];

/// Builds a statement to insert a contract with terms.
pub fn contract_insertion(terms: &str) -> String {
    format!(
        "insert into contracts \
         (symbol, currency, exchange, security_type, last_trading_day, strike, option_right, \
          multiplier, trading_class) \
         values ('AAPL', 'USD', 'SMART', {terms})"
    )
}
