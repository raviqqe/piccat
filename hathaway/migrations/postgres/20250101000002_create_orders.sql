create table orders (
    id uuid primary key default uuidv7(),
    contract_id integer not null references contracts (id),
    buy boolean not null,
    quantity numeric not null,
    created_at timestamptz not null default now()
);

create index orders_created_at_index on orders (created_at);
