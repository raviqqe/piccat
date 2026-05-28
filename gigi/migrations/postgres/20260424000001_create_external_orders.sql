create table external_orders (
    order_id uuid primary key references orders (id),
    broker broker not null,
    external_id text not null,
    metadata jsonb not null,
    created_at timestamptz not null
);
