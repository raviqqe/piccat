create table contracts (
    id integer generated always as identity primary key,
    symbol text not null check (symbol = upper(symbol)),
    currency currency not null,
    exchange text not null check (exchange = upper(exchange)),
    created_at timestamptz not null default now(),
    unique (symbol, currency, exchange)
);
