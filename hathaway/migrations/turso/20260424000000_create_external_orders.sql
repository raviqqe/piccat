create table if not exists external_orders (
    order_id uuid primary key references orders (id),
    broker text not null,
    external_id text not null,
    metadata jsonb not null,
    created_at timestamp not null
) strict;
