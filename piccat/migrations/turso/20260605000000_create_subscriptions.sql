create table if not exists subscriptions (
    contract_id integer not null references contracts(id),
    kind text not null check (
        kind in ('market_data', 'market_depth', 'contract_news')
    ),
    subscribed_at text not null,
    primary key (contract_id, kind)
) strict;

create index if not exists subscriptions_kind_contract_id_index
on subscriptions (kind, contract_id);
