create table if not exists subscriptions (
    contract_id integer not null references contracts (id),
    kind text not null,
    subscribed_at text not null,
    primary key (contract_id, kind)
) strict;
