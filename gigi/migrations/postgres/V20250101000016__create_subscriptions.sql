create table subscriptions (
    contract_id integer not null references contracts (id),
    kind subscription_kind not null,
    subscribed_at timestamptz not null,
    primary key (contract_id, kind)
);

create index subscriptions_kind_contract_id_index
on subscriptions (kind, contract_id);
