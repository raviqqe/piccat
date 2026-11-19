create table bars (
    contract_id integer not null references contracts (id),
    "interval" interval not null,
    opened_at timestamptz not null,
    open numeric not null,
    high numeric not null,
    low numeric not null,
    close numeric not null,
    volume bigint not null,
    trade_count integer not null,
    primary key (contract_id, "interval", opened_at)
);
