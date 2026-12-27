create table orders (
    id uuid primary key,
    account smallint not null references accounts(id),
    client text not null,
    contract_id integer not null references contracts(id),
    buy boolean not null,
    quantity numeric not null,
    time_in_force time_in_force not null,
    created_at timestamptz not null default now()
);

create index orders_account_created_at_index on orders (account, created_at);
