create table trade_actions (
    id uuid primary key default uuidv7(),
    decision_id uuid not null references decisions (id),
    symbol text not null,
    side text not null,
    order_type text not null,
    limit_price numeric,
    quantity numeric not null,
    rationale text not null,
    confidence numeric not null
);

create index trade_actions_decision_id_index on trade_actions (decision_id);
