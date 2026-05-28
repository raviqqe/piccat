create table price_ticks (
    contract_id integer not null references contracts (id),
    type tick_type not null,
    value numeric not null,
    created_at timestamptz not null,
    primary key (contract_id, type, created_at)
);

create index price_ticks_contract_id_type_created_at_index
on price_ticks (contract_id, type, created_at desc);
