create table if not exists price_ticks (
    contract_id integer not null references contracts (id),
    type text not null check (type in (
        'ask', 'average_volume', 'bid', 'close',
        'fifty_two_week_high', 'fifty_two_week_low', 'five_minute_volume',
        'high', 'historical_volatility', 'implied_volatility',
        'last', 'low', 'open',
        'ten_minute_volume', 'thirteen_week_high', 'thirteen_week_low',
        'three_minute_volume', 'twenty_six_week_high', 'twenty_six_week_low',
        'volume', 'vwap'
    )),
    value text not null,
    created_at timestamp not null,
    primary key (contract_id, type, created_at)
) strict;

create index if not exists price_ticks_contract_id_type_created_at_index
on price_ticks (contract_id, type, created_at desc);
