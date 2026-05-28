create table trade_actions (
    decision_id uuid not null references decisions (id),
    order_id uuid not null references orders (id),
    rationale text not null,
    confidence numeric not null,
    primary key (decision_id, order_id)
);

create index trade_actions_order_id_index on trade_actions (order_id);
