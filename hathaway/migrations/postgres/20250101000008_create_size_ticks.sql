create table size_ticks (
    contract_id integer not null references contracts (id),
    type tick_type not null,
    value bigint not null check (value >= 0),
    created_at timestamptz not null,
    primary key (contract_id, type, created_at)
);

create index size_ticks_contract_id_type_created_at_index
on size_ticks (contract_id, type, created_at desc);
