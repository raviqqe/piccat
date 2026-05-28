create table if not exists orders (
    id uuid primary key,
    contract_id integer not null references contracts (id),
    buy boolean not null,
    quantity text not null,
    paper boolean not null,
    created_at timestamp not null
) strict;

create index if not exists orders_created_at_index on orders (created_at);
