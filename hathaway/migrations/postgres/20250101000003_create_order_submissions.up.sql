create table order_submissions (
    order_id uuid primary key references orders (id),
    created_at timestamptz not null
);

create table order_fulfillments (
    order_id uuid primary key references order_submissions (order_id),
    price numeric not null,
    created_at timestamptz not null
);

create table order_failures (
    order_id uuid primary key references order_submissions (order_id),
    message text not null,
    created_at timestamptz not null
);
