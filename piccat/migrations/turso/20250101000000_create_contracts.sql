create table if not exists contracts (
    id integer primary key autoincrement,
    symbol text not null check (symbol = upper(symbol)),
    currency text not null check (currency in ('CAD', 'EUR', 'JPY', 'USD')),
    exchange text not null check (exchange = upper(exchange)),
    security_type text not null check (
        security_type in ('future', 'option', 'stock')
    ),
    last_trading_day text,
    strike text check (cast(strike as real) > 0),
    option_right text check (option_right in ('call', 'put')),
    multiplier text check (cast(multiplier as real) > 0),
    trading_class text check (trading_class <> ''),
    created_at timestamp not null default (datetime('now')),
    check (
        (security_type = 'stock') = (last_trading_day is null)
        and (security_type = 'option') = (strike is not null)
        and (security_type = 'option') = (option_right is not null)
        and (security_type = 'stock') = (multiplier is null)
        and (security_type = 'stock') = (trading_class is null)
    )
) strict;

create unique index if not exists contracts_value_index on contracts (
    symbol,
    currency,
    exchange,
    security_type,
    coalesce(last_trading_day, ''),
    coalesce(strike, ''),
    coalesce(option_right, ''),
    coalesce(multiplier, ''),
    coalesce(trading_class, '')
);
