create table price_ticks (
    contract_id uuid not null references contracts (id),
    -- TODO Make this an enum type.
    type text not null,
    value numeric not null,
    created_at timestamptz not null,
    primary key (contract_id, type, created_at)
);

create index price_ticks_contract_id_type_created_at_index
on price_ticks (contract_id, type, created_at desc);
