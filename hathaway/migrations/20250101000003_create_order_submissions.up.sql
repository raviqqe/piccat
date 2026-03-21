create table order_submissions (
    order_id uuid primary key references orders (id),
    fulfilled boolean,
    created_at timestamptz not null
);
