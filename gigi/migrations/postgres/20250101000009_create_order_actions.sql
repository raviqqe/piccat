create table order_actions (
    order_id uuid primary key references orders (id),
    rationale text not null
);
