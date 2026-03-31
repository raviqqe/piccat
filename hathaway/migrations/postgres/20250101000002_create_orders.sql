-- TODO Use the `uuidv7` function on Postgres 18.
create table orders (
    id uuid primary key,
    contract_id integer not null references contracts (id),
    buy boolean not null,
    quantity numeric not null,
    created_at timestamptz not null default now()
);

create index orders_created_at_index on orders (created_at);
