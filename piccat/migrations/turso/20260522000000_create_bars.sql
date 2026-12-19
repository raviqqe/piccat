create table if not exists bars (
    contract_id integer not null references contracts(id),
    interval integer not null,
    opened_at text not null,
    open text not null,
    high text not null,
    low text not null,
    close text not null,
    volume integer not null,
    trade_count integer not null,
    vwap text not null,
    primary key (contract_id, interval, opened_at)
) strict;
