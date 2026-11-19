create table order_fulfillments (
    order_id uuid primary key references orders (id),
    price numeric not null,
    quantity numeric not null,
    commission_amount numeric not null,
    commission_currency currency not null,
    created_at timestamptz not null
);

create index order_fulfillments_created_at_index
on order_fulfillments (created_at);

create table order_failures (
    order_id uuid primary key references orders (id),
    message text not null,
    created_at timestamptz not null
);

create index order_failures_created_at_index on order_failures (created_at);
