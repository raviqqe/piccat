create table if not exists bars (
    contract_id integer not null references contracts (id),
    interval text not null check (interval in (
        '1 minute', '5 minutes', '15 minutes', '30 minutes',
        '1 hour', '4 hours', '1 day'
    )),
    opened_at text not null,
    open text not null,
    high text not null,
    low text not null,
    close text not null,
    volume integer not null,
    trade_count integer not null,
    primary key (contract_id, interval, opened_at)
) strict;

create index if not exists bars_contract_id_interval_opened_at_index
on bars (contract_id, interval, opened_at);
