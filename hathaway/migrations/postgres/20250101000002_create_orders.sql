create table orders (
    id uuid primary key,
    contract_id uuid not null references contracts (id),
    -- TODO Use a boolean?
    side text not null,
    quantity numeric not null,
    created_at timestamptz not null
);

create index orders_created_at_index on orders (created_at);
