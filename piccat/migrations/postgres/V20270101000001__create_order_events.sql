create table order_events (
    sequence bigint generated always as identity primary key,
    order_id uuid not null references orders(id),
    kind order_event_kind not null,
    execution_id text,
    execution_revision bigint,
    price numeric,
    quantity numeric,
    executed_at timestamptz,
    commission_amount numeric,
    commission_currency currency,
    reason text,
    created_at timestamptz not null
);

create index order_events_order_id_index on order_events (order_id, sequence);

create index order_events_created_at_index on order_events (created_at);

create unique index order_events_execution_index
on order_events (order_id, kind, execution_id, execution_revision);
