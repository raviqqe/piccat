create table bars (
    contract_id integer not null references contracts (id),
    "interval" interval not null check ("interval" in (
        interval '1 minute',
        interval '5 minutes',
        interval '15 minutes',
        interval '30 minutes',
        interval '1 hour',
        interval '1 day'
    )),
    opened_at timestamptz not null,
    open numeric not null,
    high numeric not null,
    low numeric not null,
    close numeric not null,
    volume bigint not null,
    trade_count integer not null,
    primary key (contract_id, "interval", opened_at)
);

create index bars_contract_id_interval_opened_at_index
on bars (contract_id, "interval", opened_at);
