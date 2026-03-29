create table contracts (
    -- TODO Use `serial`.
    id uuid primary key default uuidv7(),
    -- TODO Check capitalization.
    symbol text not null,
    -- TODO Make this an enum type.
    currency text not null,
    -- TODO Check capitalization.
    exchange text not null,
    created_at timestamptz not null default now(),
    unique (symbol, currency, exchange)
);
