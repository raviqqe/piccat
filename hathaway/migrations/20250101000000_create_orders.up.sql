create table orders (
    id uuid primary key,
    symbol text not null,
    side text not null,
    order_type text not null,
    limit_price numeric,
    quantity numeric not null,
    failed boolean,
    created_at timestamptz not null
);

create index orders_created_at_index on orders (created_at);
