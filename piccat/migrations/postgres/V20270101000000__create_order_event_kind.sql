create type order_event_kind as enum (
    'acceptance',
    'execution',
    'commission',
    'cancellation',
    'rejection'
);
