create table subscriptions (
    contract_id integer not null references contracts (id),
    kind subscription_kind not null,
    subscribed_at timestamptz not null,
    primary key (contract_id, kind)
);
