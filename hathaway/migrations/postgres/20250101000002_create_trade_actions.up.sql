create table trade_actions (
    id uuid primary key default uuidv7(),
    decision_id uuid not null references decisions (id),
    order_id uuid not null references orders (id),
    rationale text not null,
    confidence numeric not null
);

create index trade_actions_decision_id_index on trade_actions (decision_id);
create index trade_actions_order_id_index on trade_actions (order_id);
