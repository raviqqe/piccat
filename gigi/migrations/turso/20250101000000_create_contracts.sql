create table if not exists contracts (
    id integer primary key autoincrement,
    symbol text not null check (symbol = upper(symbol)),
    currency text not null check (currency in ('CAD', 'EUR', 'JPY', 'USD')),
    exchange text not null check (exchange = upper(exchange)),
    created_at timestamp not null default (datetime('now')),
    unique (symbol, currency, exchange)
) strict;
