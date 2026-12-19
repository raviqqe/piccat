create table if not exists order_fulfillments (
    order_id uuid primary key references orders(id),
    price text not null,
    quantity text not null,
    commission_amount text not null,
    commission_currency text not null,
    created_at timestamp not null
) strict;

create index if not exists order_fulfillments_created_at_index
on order_fulfillments (
    created_at
);

create table if not exists order_failures (
    order_id uuid primary key references orders(id),
    message text not null,
    created_at timestamp not null
) strict;

create index if not exists order_failures_created_at_index on order_failures (
    created_at
);
