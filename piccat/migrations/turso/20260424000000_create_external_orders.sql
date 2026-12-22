create table if not exists external_orders (
    order_id uuid primary key references orders(id),
    broker text not null,
    external_id text not null,
    metadata jsonb not null,
    created_at timestamp not null
) strict;

create index if not exists external_orders_external_id_created_at_index
on external_orders (external_id, created_at);
