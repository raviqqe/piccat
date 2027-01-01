create table if not exists order_events (
    sequence integer primary key autoincrement,
    order_id uuid not null references orders(id),
    kind text not null check (
        kind in (
            'acceptance', 'execution', 'commission', 'cancellation', 'rejection'
        )
    ),
    execution_id text,
    execution_revision integer,
    price text,
    quantity text,
    executed_at timestamp,
    commission_amount text,
    commission_currency text check (
        commission_currency in ('CAD', 'EUR', 'JPY', 'USD')
    ),
    reason text,
    created_at timestamp not null
) strict;

create index if not exists order_events_order_id_index
on order_events (order_id, sequence);

create index if not exists order_events_created_at_index
on order_events (created_at);

create unique index if not exists order_events_execution_index
on order_events (order_id, kind, execution_id, execution_revision);
