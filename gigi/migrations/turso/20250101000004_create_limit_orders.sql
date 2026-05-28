create table if not exists limit_orders (
    order_id uuid primary key references orders (id),
    price text not null
) strict;
