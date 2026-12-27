create table if not exists orders (
    id uuid primary key,
    account integer not null references accounts(id),
    client text not null,
    contract_id integer not null references contracts(id),
    buy boolean not null,
    quantity text not null,
    time_in_force text not null,
    created_at timestamp not null
) strict;

create index if not exists orders_account_created_at_index
on orders (account, created_at);
