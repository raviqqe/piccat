create table limit_orders (
    order_id uuid primary key references orders (id),
    price numeric not null
);
