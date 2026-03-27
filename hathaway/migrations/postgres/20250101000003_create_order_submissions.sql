create table order_submissions (
    order_id uuid primary key references orders (id),
    created_at timestamptz not null
);

create table order_fulfillments (
    order_id uuid primary key references order_submissions (order_id),
    price numeric not null,
    created_at timestamptz not null
);

create index order_fulfillments_created_at_index on order_fulfillments (
    created_at
);

create table order_failures (
    order_id uuid primary key references order_submissions (order_id),
    message text not null,
    created_at timestamptz not null
);

create index order_failures_created_at_index on order_failures (created_at);
